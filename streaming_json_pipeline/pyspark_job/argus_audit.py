class Script:
    @staticmethod
    def execute(spark, input, execParams):
        import datetime as _dt
        import hashlib
        import importlib
        import json
        import logging
        import os
        import random as _random
        import re
        import sys
        import time
        import traceback
        import zipfile

        from pyspark.sql import functions as F
        from pyspark.sql import Window

        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s - %(levelname)s - %(message)s",
        )
        logger = logging.getLogger("argus_audit")

        # ---------------------------------------------------------- params
        ep = dict(execParams or {})
        today_utc = _dt.datetime.utcnow().date()
        run_date = ep.get("run_date") or today_utc.isoformat()
        _run_dt = _dt.date.fromisoformat(run_date)

        # ============================================================
        # PROFILE PARAMETERS (provided manually instead of auto-discovery)
        # ============================================================
        parameter_name = ep.get("parameter_name") #${parameter_name}
        if not parameter_name:
            raise ValueError("Profile parameter 'parameter_name' is required")

        region_id = ep.get("region_id") #${region_id}
        if not region_id:
            raise ValueError("Profile parameter 'region_id' is required")
        region_id = int(region_id)

        start_date = ep.get("start_date") or (_run_dt - _dt.timedelta(days=60)).isoformat() #${start_date}
        end_date = ep.get("end_date") or run_date #${end_date}

        context_attributes_raw = ep.get("context_attributes_list") #${context_attributes_list}
        if not context_attributes_raw:
            raise ValueError("Profile parameter 'context_attributes_list' is required")
        context_attributes_list = [
            a.strip() for a in context_attributes_raw.split(",") if a.strip()
        ]
        if not context_attributes_list:
            raise ValueError("context_attributes_list must contain at least one attribute")

        tgpt_workflow_id = ep.get("tgpt_workflow_id") #${tgpt_workflow_id}
        if not tgpt_workflow_id:
            raise ValueError("Profile parameter 'tgpt_workflow_id' is required")

        llm_answer = ep.get("llm_answer") #${llm_answer}
        if not llm_answer:
            raise ValueError("Profile parameter 'llm_answer' is required")

        # ============================================================
        # Other configurable params (same as original)
        # ============================================================
        output_bucket = ep.get("output_bucket", "parameterized_convergence-result-bucket")
        output_prefix = ep.get("output_prefix", "argus_audit").strip("/")
        bedrock_region = ep.get("bedrock_region", "us-east-1")
        random_seed = int(ep.get("random_seed", 42))
        force_rerun = bool(ep.get("force_rerun", False))

        s3_root = "s3://{}/{}".format(output_bucket, output_prefix)
        wide_root = "{}/wide_format".format(s3_root)
        emb_root = "{}/embeddings".format(s3_root)
        clust_root = "{}/clusters".format(s3_root)
        logs_root = "{}/logs/run_date={}".format(s3_root, run_date)
        state_root = "{}/state/run_date={}".format(s3_root, run_date)

        logger.info(
            "argus_audit_parameterized: run_date=%s start=%s end=%s "
            "parameter_name=%s region_id=%s tgpt_workflow_id=%s llm_answer=%s "
            "context_attrs=%s",
            run_date, start_date, end_date, parameter_name, region_id,
            tgpt_workflow_id, llm_answer, context_attributes_list,
        )

        # =================================================================
        # Nested helpers (closures; capture spark/logger from enclosing scope)
        # =================================================================

        # ------- path helpers --------------------------------------------
        def slug_llm_answer(s):
            s = "" if s is None else str(s)
            slug = re.sub(r"[^a-z0-9]+", "_", s.lower()).strip("_")[:50]
            digest = hashlib.sha256(s.encode("utf-8", errors="ignore")).hexdigest()[:8]
            return "{}__{}".format(slug or "empty", digest)

        def iteration_basename(parameter_group, region_id_val, llm_answer):
            return "{}__region={}__llm_answer={}__run_date={}".format(
                parameter_group,
                region_id_val,
                slug_llm_answer(llm_answer),
                run_date,
            )

        def wide_csv_path(basename):
            return "{}/{}.csv".format(wide_root, basename)

        def emb_csv_path(basename):
            return "{}/{}.csv".format(emb_root, basename)

        def clusters_csv_path(basename):
            return "{}/{}.csv".format(clust_root, basename)

        # ------- hadoop fs helpers ---------------------------------------
        def hadoop_fs(path):
            sc = spark.sparkContext
            jvm = sc._jvm
            hadoop_conf = sc._jsc.hadoopConfiguration()
            uri = jvm.java.net.URI(path)
            fs = jvm.org.apache.hadoop.fs.FileSystem.get(uri, hadoop_conf)
            return fs, jvm.org.apache.hadoop.fs.Path(path)

        def s3_object_exists(path):
            try:
                fs, p = hadoop_fs(path)
                return fs.exists(p)
            except Exception as exc:
                logger.warning("s3_object_exists check failed for %s: %s", path, exc)
                return False

        def hadoop_write_bytes(path, data_bytes):
            fs, p = hadoop_fs(path)
            os_ = fs.create(p, True)
            try:
                os_.write(bytearray(data_bytes))
            finally:
                os_.close()

        # ------- manifest / event logs -----------------------------------
        log_events = []

        def log_event(**kwargs):
            kwargs.setdefault("ts", _dt.datetime.utcnow().isoformat() + "Z")
            line = json.dumps(kwargs, default=str)
            logger.info("EVENT %s", line)
            log_events.append(line)

        def write_manifest(entries):
            manifest = {
                "run_date": run_date,
                "start_date": start_date,
                "end_date": end_date,
                "parameter_name": parameter_name,
                "region_id": region_id,
                "llm_answer": llm_answer,
                "tgpt_workflow_id": tgpt_workflow_id,
                "context_attributes_list": context_attributes_list,
                "generated_at": _dt.datetime.utcnow().isoformat() + "Z",
                "iterations": entries,
            }
            path = "{}/_manifest.json".format(state_root)
            try:
                hadoop_write_bytes(
                    path, json.dumps(manifest, default=str).encode("utf-8")
                )
                logger.info("Manifest -> %s", path)
            except Exception as exc:
                logger.warning("Manifest write failed: %s", exc)

        def flush_logs():
            if not log_events:
                return
            path = "{}/events.jsonl".format(logs_root)
            try:
                hadoop_write_bytes(path, ("\n".join(log_events)).encode("utf-8"))
            except Exception as exc:
                logger.warning("Log flush write failed: %s", exc)

        # ------- sideloaded deps (numpy/pandas/sklearn/hdbscan) ----------
        def load_deps():
            SIDELOAD_EXTRACT_ROOT = "/tmp/sideloaded"
            SIDELOAD_PKG_DIR = os.path.join(SIDELOAD_EXTRACT_ROOT, "package_deps")
            SIDELOAD_ZIP_CANDIDATES = [
                "/tmp/dependency_packages_linux.zip",
                "/tmp/sideloaded/dependency_packages_linux.zip",
                "/tmp/dependency_packages.zip",
                "/tmp/sideloaded/dependency_packages.zip",
            ]

            if os.path.isdir(SIDELOAD_PKG_DIR):
                if SIDELOAD_PKG_DIR not in sys.path:
                    sys.path.insert(0, SIDELOAD_PKG_DIR)
            else:
                found_zip = None
                for candidate in SIDELOAD_ZIP_CANDIDATES:
                    if os.path.isfile(candidate):
                        found_zip = candidate
                        break
                if found_zip is None:
                    raise FileNotFoundError("Sideloaded dependency zip not found")
                os.makedirs(SIDELOAD_EXTRACT_ROOT, exist_ok=True)
                with zipfile.ZipFile(found_zip, "r") as zf:
                    zf.extractall(SIDELOAD_EXTRACT_ROOT)
                if SIDELOAD_PKG_DIR not in sys.path:
                    sys.path.insert(0, SIDELOAD_PKG_DIR)

            _np = importlib.import_module("numpy")
            _pd = importlib.import_module("pandas")
            _sk = importlib.import_module("sklearn.cluster")
            _hdb = importlib.import_module("hdbscan")
            logger.info("deps: numpy, pandas, sklearn, hdbscan loaded from sideload")
            return _np, _pd, _sk.KMeans, _hdb

        _deps_cell = []

        def get_deps():
            if not _deps_cell:
                _deps_cell.append(load_deps())
            return _deps_cell[0]

        # ------- bedrock + embeddings ------------------------------------
        def get_bedrock_client(region):
            import boto3
            from botocore.config import Config as BotoConfig

            creds_path = "/tmp/cradle.credentials"
            retry_cfg = BotoConfig(retries={"max_attempts": 10, "mode": "adaptive"})
            if os.path.exists(creds_path):
                with open(creds_path, "r") as f:
                    c = json.loads(f.read())
                ak = c.get("accessKeyId") or c.get("AWSAccessKeyId")
                sk = c.get("secretKeyId") or c.get("AWSSecretKey") or c.get("secretAccessKey")
                st = c.get("sessionToken")
                return boto3.client(
                    "bedrock-runtime",
                    region_name=region,
                    aws_access_key_id=ak,
                    aws_secret_access_key=sk,
                    aws_session_token=st,
                    config=retry_cfg,
                )
            logger.warning("No cradle creds, using default chain")
            return boto3.client("bedrock-runtime", region_name=region, config=retry_cfg)

        def gen_embeddings(texts, np_mod, max_retries=8, batch_size=96):
            from botocore.exceptions import ClientError

            if not texts:
                return np_mod.zeros((0, 1), dtype="float32")

            bedrock = get_bedrock_client(bedrock_region)
            embs = []
            total = len(texts)
            for i in range(0, total, batch_size):
                batch = [(t or "")[:2048] for t in texts[i : i + batch_size]]
                body = json.dumps({"texts": batch, "input_type": "search_document"})
                for attempt in range(1, max_retries + 1):
                    try:
                        resp = bedrock.invoke_model(
                            modelId="cohere.embed-v4:0",
                            body=body,
                            contentType="application/json",
                        )
                        result = json.loads(resp["body"].read())
                        vecs = (
                            result["embeddings"].get("float", [])
                            if isinstance(result["embeddings"], dict)
                            else result["embeddings"]
                        )
                        embs.extend(vecs)
                        break
                    except ClientError as e:
                        code = e.response["Error"]["Code"]
                        if code in (
                            "ThrottlingException",
                            "ProvisionedThroughputExceededException",
                        ):
                            if attempt == max_retries:
                                raise
                            sleep_s = min(60, (2 ** attempt)) + _random.uniform(0, 1)
                            time.sleep(sleep_s)
                        else:
                            raise
                if (i // batch_size) % 20 == 0:
                    logger.info("Embedded %d/%d", min(i + batch_size, total), total)
            return np_mod.asarray(embs, dtype="float32")

        # ------- clustering internals ------------------------------------
        def cluster_k(n):
            if n >= 50000:
                return 100
            if n >= 20000:
                return 50
            if n >= 10000:
                return 40
            if n >= 5000:
                return 25
            if n >= 2000:
                return 10
            if n >= 500:
                return 5
            return max(2, n // 100)

        def run_kmeans(embs, KMeans, np_mod):
            n = len(embs)
            k = min(cluster_k(n), max(1, n))
            logger.info("KMeans: %d rows -> %d clusters", n, k)
            if n < k or k <= 1:
                return np_mod.zeros(n, dtype=int)
            return KMeans(
                n_clusters=k, random_state=random_seed, n_init=10
            ).fit_predict(embs)

        def run_hdbscan(embs, hdbscan_mod, np_mod):
            if len(embs) < 3:
                return np_mod.full(len(embs), -1)
            return hdbscan_mod.HDBSCAN(
                min_cluster_size=5, min_samples=3, metric="euclidean"
            ).fit_predict(embs)

        def dist_groups(embs, labels, np_mod, rng):
            assert len(embs) == len(labels), (
                "dist_groups: embs and labels must be row-aligned"
            )
            dists = np_mod.zeros(len(embs), dtype="float64")
            grps = np_mod.empty(len(embs), dtype=object)
            for lbl in np_mod.unique(labels):
                m = labels == lbl
                if lbl == "combined_noise":
                    d = rng.random(int(m.sum()))
                else:
                    ce = embs[m]
                    d = np_mod.linalg.norm(ce - ce.mean(axis=0), axis=1)
                dists[m] = d
                if len(d) > 1:
                    p30, p70 = np_mod.percentile(d, [30, 70])
                    grps[m] = np_mod.where(
                        d <= p30, "near", np_mod.where(d <= p70, "mid", "far")
                    )
                else:
                    grps[m] = "near"
            return dists, grps

        def sample_fn(pdf, class_name, pd_mod):
            s = len(pdf) / 900
            kn = max(1, int(12 * s))
            km = max(1, int(12 * s))
            kf = max(1, int(15 * s))
            parts = []
            for cid in pdf["inner_cluster_id"].unique():
                cl = pdf[pdf["inner_cluster_id"] == cid]
                for g, k in [("near", kn), ("mid", km), ("far", kf)]:
                    sub = cl[cl["distance_group"] == g]
                    if sub.empty:
                        continue
                    r = sub.iloc[::k].copy()
                    r["sampling_k"] = k
                    r["sampling_class"] = class_name
                    parts.append(r)
            return pd_mod.concat(parts, ignore_index=True) if parts else pd_mod.DataFrame()

        # ------- write helpers -------------------------------------------
        def write_single_csv(sdf, output_path):
            """Write a Spark DF as a single CSV file at output_path."""
            (
                sdf.coalesce(1)
                .write.mode("overwrite")
                .option("header", True)
                .csv(output_path)
            )

        def write_embeddings_csv(pdf, embeddings, id_col, output_path, pd_mod):
            emb_df = pd_mod.DataFrame(
                {
                    id_col: pdf[id_col].values,
                    "embedding": [
                        ",".join("{:.6f}".format(x) for x in row) for row in embeddings
                    ],
                }
            )
            write_single_csv(spark.createDataFrame(emb_df), output_path)

        # ------- stage 6: clustering on the in-memory wide DF ------------
        def run_clustering_iteration(
            wide_df,
            param_name,
            region_id_val,
            llm_answer,
            text_col,
            class_col,
            id_col,
            context_cols,
            embeddings_path,
            output_path,
        ):
            """Embed + cluster the in-memory wide DataFrame. Writes the
            embeddings and clusters CSVs to S3 and returns the clusters
            Spark DataFrame (empty-schema DF if nothing to emit)."""
            context_cols = list(context_cols or [])
            logger.info(
                "clustering: param=%s region=%s llm_answer_len=%d",
                param_name, region_id_val, len(llm_answer or ""),
            )

            np_mod, pd_mod, KMeans, hdbscan_mod = get_deps()
            rng = np_mod.random.default_rng(random_seed)

            if text_col not in wide_df.columns:
                raise ValueError(
                    "text_col '{}' not found in wide DF. Available: {}".format(
                        text_col, wide_df.columns
                    )
                )

            sdf = wide_df.filter(F.col(text_col).isNotNull()).cache()
            row_count = sdf.count()
            logger.info("Wide DF rows after null-text filter: %d", row_count)

            if row_count == 0:
                logger.warning(
                    "No rows after null-text filter - writing empty clusters CSV"
                )
                empty = spark.createDataFrame([], "col1: string")
                write_single_csv(empty, output_path)
                sdf.unpersist()
                return empty

            # Class partition
            if class_col in sdf.columns:
                sdf = sdf.withColumn(
                    "_class", F.upper(F.trim(F.col(class_col).cast("string")))
                )
                class_names = [
                    r[0]
                    for r in sdf.select("_class").distinct().collect()
                    if r[0] is not None
                ]
                if not class_names:
                    class_names = ["ALL_DATA"]
                    sdf = sdf.withColumn("_class", F.lit("ALL_DATA"))
            else:
                logger.warning(
                    "class_col '%s' not in wide DF - using single ALL_DATA class",
                    class_col,
                )
                class_names = ["ALL_DATA"]
                sdf = sdf.withColumn("_class", F.lit("ALL_DATA"))

            context_cols_available = [c for c in context_cols if c in sdf.columns]
            logger.info(
                "Context cols available: %d of %d (%s)",
                len(context_cols_available),
                len(context_cols),
                context_cols_available,
            )

            pdf = sdf.toPandas()
            sdf.unpersist()
            logger.info("Collected %d rows to driver", len(pdf))

            llm_embs = gen_embeddings(
                pdf[text_col].astype(str).tolist(), np_mod=np_mod
            )
            assert len(pdf) == llm_embs.shape[0]

            write_embeddings_csv(
                pdf=pdf,
                embeddings=llm_embs,
                id_col=id_col,
                output_path=embeddings_path,
                pd_mod=pd_mod,
            )

            final = []
            for cn in class_names:
                mask = pdf["_class"] == cn
                if not mask.any():
                    continue
                pc = pdf.loc[mask].reset_index(drop=True)
                ec = llm_embs[mask.values]
                logger.info("Class %s: %d rows", cn, len(pc))

                pc["outer_cluster_id"] = run_kmeans(ec, KMeans, np_mod)

                if not context_cols_available:
                    raise ValueError(
                        "No context columns available for inner clustering. "
                        "Requested: {}. Available in wide DF: {}. Refusing to "
                        "silently fall back to text_col because it would "
                        "change the clustering signal.".format(
                            context_cols, list(pc.columns)
                        )
                    )

                n_rows = len(pc)
                inner_ids = [None] * n_rows
                is_noise_arr = [False] * n_rows
                ctx_embs_by_row = None

                for oc in sorted(pc["outer_cluster_id"].unique()):
                    om = pc["outer_cluster_id"] == oc
                    row_positions = np_mod.where(om.values)[0]
                    op = pc.loc[om]

                    ct = (
                        op[context_cols_available]
                        .fillna("")
                        .astype(str)
                        .apply(lambda r: "\n".join(r), axis=1)
                        .tolist()
                    )
                    ce = gen_embeddings(ct, np_mod=np_mod)

                    if ctx_embs_by_row is None:
                        ctx_embs_by_row = np_mod.zeros(
                            (n_rows, ce.shape[1]), dtype="float32"
                        )
                    ctx_embs_by_row[row_positions] = ce

                    il = run_hdbscan(ce, hdbscan_mod, np_mod)

                    for k, l in enumerate(il):
                        pc_idx = int(row_positions[k])
                        if l == -1:
                            inner_ids[pc_idx] = "noise_{}_{}".format(oc, k)
                            is_noise_arr[pc_idx] = True
                        else:
                            inner_ids[pc_idx] = "{}_{}".format(oc, l)
                            is_noise_arr[pc_idx] = False

                pc["inner_cluster_id"] = inner_ids
                pc["is_noise"] = is_noise_arr
                pc.loc[pc["is_noise"], "inner_cluster_id"] = "combined_noise"

                d, g = dist_groups(
                    ctx_embs_by_row,
                    pc["inner_cluster_id"].values,
                    np_mod,
                    rng,
                )
                pc["distance_to_centroid"] = d
                pc["distance_group"] = g
                pc["class_name"] = cn
                pc["param_name"] = param_name
                pc["region_id"] = region_id_val
                pc["llm_answer"] = llm_answer

                s = sample_fn(pc, cn, pd_mod)
                if not s.empty:
                    final.append(s)

            if not final:
                logger.warning("No samples generated - writing empty clusters CSV")
                empty = spark.createDataFrame([], "col1: string")
                write_single_csv(empty, output_path)
                return empty

            df = (
                pd_mod.concat(final, ignore_index=True)
                .sample(frac=1, random_state=random_seed)
                .reset_index(drop=True)
            )

            for c in df.columns:
                if df[c].dtype == object:
                    df[c] = df[c].astype(str)
            logger.info("Final samples: %d", len(df))

            out_sdf = spark.createDataFrame(df)
            write_single_csv(out_sdf, output_path)
            logger.info("Clusters CSV -> %s", output_path)
            return out_sdf

        # =================================================================
        # Stage 1 - Log profile parameters
        # =================================================================
        logger.info(
            "Stage 1: Using profile parameters - parameter_name=%s, region_id=%s, "
            "tgpt_workflow_id=%s",
            parameter_name, region_id, tgpt_workflow_id,
        )

        # =================================================================
        # Stage 2 - Load consensus for the given parameter_name, region_id, llm_answer
        # =================================================================
        logger.info("Stage 2: loading consensus slice for parameter=%s region=%s llm_answer=%s",
                    parameter_name, region_id, llm_answer)

        consensus_all = (
            spark.table("tops_arg_consensus_akc_v3")
            .filter(F.col("parameter_group") == parameter_name)
            .filter(F.col("region_id") == region_id)
            .filter(F.trim("llm_answer") == llm_answer)
            .filter(F.col("llm_null") == 0)
            .filter(F.col("input_null") == 0)
            .filter(
                F.col("uow_completed_at").between(
                    "{} 00:00:00".format(start_date),
                    "{} 23:59:59".format(end_date),
                )
            )
            .select(
                F.col("caseelementid").alias("case_element_id"),
                "region_id",
                "caseid",
                "fuzzy_wp_id",
                "queue_group",
                "queue_marketplace",
                "parameter_group",
                "llm_answer",
                "llm_reason",
                F.col("login_input").alias("_login_input"),
                "consensus",
                "definition_name",
                "uow_completed_at",
            )
            .cache()
        )
        consensus_count = consensus_all.count()
        log_event(stage="stage2_consensus_loaded", row_count=consensus_count)

        empty_clusters_schema = (
            "param_name STRING, region_id INT, llm_answer STRING, "
            "class_name STRING, execution_id STRING, case_element_id STRING, "
            "outer_cluster_id INT, inner_cluster_id STRING, "
            "distance_to_centroid DOUBLE, distance_group STRING, "
            "sampling_k INT, sampling_class STRING, "
            "clusters_path STRING, status STRING"
        )

        if consensus_count == 0:
            logger.warning("No consensus rows found - exiting")
            write_manifest([])
            flush_logs()
            return spark.createDataFrame([], empty_clusters_schema)

        # =================================================================
        # Stage 3 - Load tgpt data
        # =================================================================
        logger.info("Stage 3: loading trust_gpt_output_prod slice")

        tgpt_all = (
            spark.table("trust_gpt_output_prod")
            .filter(
                F.col("workflow_execution_date").between(start_date, end_date)
            )
            .filter(F.col("workflow_name") == tgpt_workflow_id)
            .select(
                "execution_id",
                "uow_id",
                "attribute_name",
                "attribute_value",
                "workflow_name",
                F.col("workflow_version").alias("tgpt_workflow_version"),
                "workflow_execution_date",
                "created_date",
            )
            .cache()
        )
        log_event(stage="stage3_tgpt_loaded", row_count=tgpt_all.count())

        # =================================================================
        # Stage 4 - Build wide format, embed, and cluster
        # =================================================================
        logger.info("Processing single llm_answer=%s", llm_answer)

        manifest_entries = []
        iteration_clusters = []

        def tag_clusters_df(sdf, param_name_val, region_id_val, llm_answer_val,
                            status, clusters_path_val):
            return (
                sdf.withColumn("param_name", F.lit(param_name_val))
                .withColumn("region_id", F.lit(region_id_val))
                .withColumn("llm_answer", F.lit(llm_answer_val))
                .withColumn("clusters_path", F.lit(clusters_path_val))
                .withColumn("status", F.lit(status))
            )

        basename = iteration_basename(parameter_name, region_id, llm_answer)
        clusters_path = clusters_csv_path(basename)
        wide_path = wide_csv_path(basename)
        emb_path = emb_csv_path(basename)

        entry = {
            "parameter_group": parameter_name,
            "region_id": region_id,
            "llm_answer": llm_answer,
            "basename": basename,
            "wide_path": wide_path,
            "embeddings_path": emb_path,
            "clusters_path": clusters_path,
            "status": None,
        }
        t0 = time.time()

        # --------- skip on existing clusters unless force_rerun
        if not force_rerun and s3_object_exists(clusters_path):
            entry["status"] = "skipped_already_done"
            entry["duration_ms"] = int((time.time() - t0) * 1000)
            log_event(stage="iteration_skip_done", **entry)
            manifest_entries.append(entry)
        else:
            try:
                # =========================================================
                # Consensus is already filtered by parameter_name, region_id,
                # and llm_answer at Stage 3
                # =========================================================
                photon_col = "photon_{}".format(parameter_name)
                cons_tuple = consensus_all.withColumnRenamed("_login_input", photon_col)

                # =========================================================
                # Pivot tgpt attributes into wide format
                # =========================================================
                answer_attr = "result.{}.answer".format(parameter_name)
                response_attr = "result.{}.llm_response".format(parameter_name)
                processed_attr = "result.{}.llm_response_processed".format(
                    parameter_name
                )

                result_cols_map = {
                    answer_attr: "result_{}_answer".format(parameter_name),
                    response_attr: "result_{}_llm_response".format(parameter_name),
                    processed_attr: "result_{}_llm_response_processed".format(
                        parameter_name
                    ),
                }

                # Fix 4: inline guarded_map — context attrs are an identity mapping
                all_attr_map = dict(result_cols_map)
                all_attr_map.update({k: k for k in context_attributes_list})

                tgpt_tuple = tgpt_all.filter(
                    F.col("attribute_name").isin(list(all_attr_map.keys()))
                )

                # Fix 1: removed redundant duplicate-attribute check block.
                # dup_df.count() fired an extra Spark job purely for logging;
                # deduplication via row_number() below runs unconditionally anyway.
                w_first = (
                    Window.partitionBy("execution_id", "attribute_name")
                    .orderBy(F.col("created_date").asc_nulls_last())
                )
                tgpt_dedup = (
                    tgpt_tuple.withColumn("_rn", F.row_number().over(w_first))
                    .filter(F.col("_rn") == 1)
                    .drop("_rn")
                )

                wide_tgpt = (
                    tgpt_dedup.groupBy(
                        "execution_id",
                        "uow_id",
                        "workflow_name",
                        F.col("tgpt_workflow_version").alias("workflow_version"),
                        "workflow_execution_date",
                    )
                    .pivot("attribute_name", list(all_attr_map.keys()))
                    .agg(F.first("attribute_value", ignorenulls=True))
                )

                for attr_name, out_name in all_attr_map.items():
                    if attr_name in wide_tgpt.columns and attr_name != out_name:
                        wide_tgpt = wide_tgpt.withColumnRenamed(attr_name, out_name)

                # Context attribute completeness check
                missing_keys = []
                for k in context_attributes_list:
                    if k not in wide_tgpt.columns:
                        missing_keys.append(k)
                        continue
                    non_null = wide_tgpt.filter(F.col(k).isNotNull()).limit(1).count()
                    if non_null == 0:
                        missing_keys.append(k)

                if missing_keys:
                    entry["status"] = "skipped_missing_context_attributes"
                    entry["missing_context_attributes"] = missing_keys
                    entry["duration_ms"] = int((time.time() - t0) * 1000)
                    log_event(stage="iteration_skip_missing_context_attrs", **entry)
                    manifest_entries.append(entry)
                    raise RuntimeError("Missing context attributes: {}".format(missing_keys))

                # =========================================================
                # Stage 5 - Wide format join + write CSV
                # =========================================================
                wide = (
                    cons_tuple.join(
                        wide_tgpt,
                        cons_tuple["case_element_id"] == wide_tgpt["uow_id"],
                        "inner",
                    )
                    .drop("uow_id")
                    .select(
                        "execution_id",
                        "case_element_id",
                        "region_id",
                        "caseid",
                        "fuzzy_wp_id",
                        "workflow_name",
                        "workflow_version",
                        "workflow_execution_date",
                        result_cols_map[answer_attr],
                        result_cols_map[response_attr],
                        result_cols_map[processed_attr],
                        *context_attributes_list,
                        photon_col,
                        "consensus",
                    )
                )

                wide_count = wide.count()
                entry["wide_row_count"] = wide_count
                if wide_count == 0:
                    entry["status"] = "skipped_empty_wide"
                    entry["duration_ms"] = int((time.time() - t0) * 1000)
                    log_event(stage="iteration_skip_empty_wide", **entry)
                    manifest_entries.append(entry)
                    raise RuntimeError("Empty wide join result")

                (
                    wide.coalesce(1)
                    .write.mode("overwrite")
                    .option("header", True)
                    .option("escape", '"')
                    .csv(wide_path)
                )
                log_event(
                    stage="wide_written",
                    parameter_group=parameter_name,
                    region_id=region_id,
                    wide_path=wide_path,
                    row_count=wide_count,
                )

                # =========================================================
                # Embed + cluster
                # =========================================================
                clusters_sdf = run_clustering_iteration(
                    wide_df=wide,
                    param_name=parameter_name,
                    region_id_val=region_id,
                    llm_answer=llm_answer,
                    text_col=result_cols_map[response_attr],
                    class_col=photon_col,
                    id_col="execution_id",
                    context_cols=context_attributes_list,
                    embeddings_path=emb_path,
                    output_path=clusters_path,
                )

                if "inner_cluster_id" in clusters_sdf.columns:
                    iteration_clusters.append(
                        tag_clusters_df(
                            clusters_sdf,
                            parameter_name,
                            region_id,
                            llm_answer,
                            "success",
                            clusters_path,
                        )
                    )

                entry["status"] = "success"
                entry["duration_ms"] = int((time.time() - t0) * 1000)
                log_event(stage="iteration_success", **entry)
                manifest_entries.append(entry)

            except Exception as exc:
                if not entry["status"]:
                    entry["status"] = "failed"
                    entry["error_class"] = type(exc).__name__
                    entry["error_message"] = str(exc)
                    entry["duration_ms"] = int((time.time() - t0) * 1000)
                    logger.error(
                        "Iteration failed: param=%s region=%s llm_answer=%s err=%s",
                        parameter_name, region_id, llm_answer, exc,
                    )
                    logger.error(traceback.format_exc())
                    log_event(stage="iteration_failed", **entry)
                    manifest_entries.append(entry)

        write_manifest(manifest_entries)
        flush_logs()

        summary = {
            "run_date": run_date,
            "parameter_name": parameter_name,
            "region_id": region_id,
            "total": len(manifest_entries),
            "success": sum(1 for e in manifest_entries if e["status"] == "success"),
            "failed": sum(1 for e in manifest_entries if e["status"] == "failed"),
            "skipped": sum(
                1
                for e in manifest_entries
                if e["status"] and e["status"].startswith("skipped_")
            ),
        }
        logger.info("Run summary: %s", summary)

        # =================================================================
        # Return value - single pyspark DataFrame
        # =================================================================
        if not iteration_clusters:
            logger.warning(
                "No successful iteration produced clusters - returning empty DF"
            )
            return spark.createDataFrame([], empty_clusters_schema)

        return iteration_clusters[0]
