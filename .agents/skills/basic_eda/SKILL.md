---
name: Basic Exploratory Data Analysis (EDA)
description: A comprehensive guide and set of instructions for performing robust Exploratory Data Analysis on tabular data using Python, Pandas, Matplotlib, and Seaborn.
---

# Basic Exploratory Data Analysis (EDA) Skill

This skill provides a structured approach for performing Exploratory Data Analysis on a new dataset. When asked to perform EDA, thoroughly follow these steps using standard Python data science libraries. The goal of EDA is to understand the data, find patterns, spot anomalies, and prepare hypotheses for modeling or further analysis.

## Prerequisite Tools
Ensure the following libraries are installed (or install them if missing):
- `pandas`
- `numpy`
- `matplotlib`
- `seaborn`
- `scipy` (optional, for advanced statistical tests)

---

## Instructions & Steps for Basic EDA

### 1. Data Loading and Initial Inspection
Load the data and get a foundational understanding of its structure, missing values, and potential duplicates.
```python
import pandas as pd
import numpy as np
import matplotlib.pyplot as plt
import seaborn as sns

# Load the data (adjust loading function based on file type)
df = pd.read_csv('dataset.csv')

# 1. Preview the data
print("========== Data Head ==========")
display(df.head()) # Use print() if not in a Jupyter environment

# 2. Check the dimensions
print("\n========== Data Shape ==========")
print(f"Rows: {df.shape[0]}, Columns: {df.shape[1]}")

# 3. Understand data types and non-null counts
print("\n========== Data Info ==========")
df.info()

# 4. Check for duplicate rows
duplicates = df.duplicated().sum()
print(f"\n========== Duplicates ==========")
print(f"Number of duplicate rows: {duplicates}")
```

### 2. Descriptive Statistics
Generate statistical summaries for numerical and categorical features to understand statistical distributions and cardinality.
```python
# Summary statistics for numerical columns
print("\n========== Numerical Summary ==========")
display(df.describe().T)

# Check Skewness for numerical columns
num_cols = df.select_dtypes(include=np.number).columns.tolist()
if num_cols:
    print("\n========== Skewness ==========")
    print(df[num_cols].skew().sort_values(ascending=False))

# Summary for categorical columns
print("\n========== Categorical Summary ==========")
categorical_cols = df.select_dtypes(include=['object', 'category']).columns.tolist()
if categorical_cols:
    display(df.describe(include=['object', 'category']).T)

# Check Cardinality (number of unique values) of categorical columns
print("\n========== Categorical Cardinality ==========")
for col in categorical_cols:
    print(f"{col}: {df[col].nunique()} unique values")
```

### 3. Missing Values and Constant Features Analysis
Identify missing data patterns and remove columns containing no useful variance.
```python
# Check for missing values
missing_data = df.isnull().sum()
missing_data = missing_data[missing_data > 0].sort_values(ascending=False)

if not missing_data.empty:
    print("\n========== Missing Values ==========")
    missing_percent = (missing_data / len(df)) * 100
    missing_df = pd.DataFrame({'Missing Count': missing_data, 'Percentage (%)': missing_percent})
    display(missing_df)
else:
    print("\n========== Missing Values ==========")
    print("No missing values found.")

# Identify constant features (single unique value across all rows)
constant_features = [col for col in df.columns if df[col].nunique() <= 1]
print(f"\n========== Constant Features ==========")
print(f"Features with 1 or fewer unique values: {constant_features}")
```

### 4. Univariate Analysis
Analyze individual variables through visualizations. *Note: If dataset is huge, consider sampling it first `df.sample(n=10000)`.*
```python
# For numerical columns: Histograms & Boxplots
for col in num_cols:
    plt.figure(figsize=(12, 4))
    
    # Histogram
    plt.subplot(1, 2, 1)
    sns.histplot(df[col], kde=True, bins=30)
    plt.title(f'Distribution of {col}')
    
    # Boxplot to identify outliers visually
    plt.subplot(1, 2, 2)
    sns.boxplot(x=df[col])
    plt.title(f'Boxplot of {col}')
    
    plt.tight_layout()
    plt.show()

# For categorical columns: Countplots
for col in categorical_cols:
    # Skip columns with too many unique values (high cardinality like IDs)
    if df[col].nunique() > 50:
        print(f"Skipping visualization for {col} due to high cardinality.")
        continue
        
    plt.figure(figsize=(10, 5))
    top_categories = df[col].value_counts().nlargest(15).index
    sns.countplot(y=df[col], order=top_categories, palette='viridis')
    plt.title(f'Count Plot of {col} (Top 15 Categories)')
    plt.tight_layout()
    plt.show()
```

### 5. Bivariate / Multivariate Analysis
Understand the relationships between different variables and identify potential strong predictors.
```python
# 1. Correlation matrix (Numerical only)
if len(num_cols) > 1:
    plt.figure(figsize=(12, 10))
    corr_matrix = df[num_cols].corr()
    # Mask the upper triangle for better visual layout
    mask = np.triu(np.ones_like(corr_matrix, dtype=bool))
    sns.heatmap(corr_matrix, mask=mask, annot=True, cmap='coolwarm', fmt=".2f", vmin=-1, vmax=1)
    plt.title('Correlation Matrix')
    plt.show()

# 2. Pairplot for numerical variables
if 1 < len(num_cols) <= 8:
    # Highly recommended to sample the dataframe to avoid system crashes on large datasets
    sns.pairplot(df[num_cols].sample(min(1000, len(df))))
    plt.show()

# 3. Categorical vs Numerical (Example Template)
# Replace 'target_num_col' and 'cat_col' with actual column names
# plt.figure(figsize=(10, 6))
# sns.boxplot(x='cat_col', y='target_num_col', data=df)
# plt.xticks(rotation=45)
# plt.title('Categorical vs Numerical Relationship')
# plt.show()
```

### 6. Outlier Detection Strategy (Statistical)
A summary check on outliers via the standard IQR (Interquartile Range) method.
```python
def find_outliers_iqr(dataframe, column):
    Q1 = dataframe[column].quantile(0.25)
    Q3 = dataframe[column].quantile(0.75)
    IQR = Q3 - Q1
    lower_bound = Q1 - 1.5 * IQR
    upper_bound = Q3 + 1.5 * IQR
    outliers = dataframe[(dataframe[column] < lower_bound) | (dataframe[column] > upper_bound)]
    return len(outliers)

print("\n========== Outlier Counts (IQR Method) ==========")
for col in num_cols:
    outlier_count = find_outliers_iqr(df, col)
    if outlier_count > 0:
        pct = round(outlier_count / len(df) * 100, 2)
        print(f"{col}: {outlier_count} outliers ({pct}%)")
```

### 7. Summary and Next Steps
After completing the visual and statistical analysis, synthesize your key findings in a readable markdown format, focusing on:
- **Data Quality Issues**: Identify duplicate rows, constant columns, missing data patterns, and mixed-type columns. Recommend handling strategies (e.g., specific imputation methods vs. dropping rows/columns).
- **Distributions & Anomalies**: Summarize variables with high skewness, extreme outliers, or heavy-tail distributions.
- **Correlations & Relationships**: Highlight highly correlated numeric features (multicollinearity risk) and strong relationships with any target variable.
- **Feature Engineering Ideas**: Suggest potential transformations (log scaling for heavy skewness), date parsing operations, and binning or target-encoding categorical variables.
