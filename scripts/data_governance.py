import os
import json
from datetime import datetime
from pyspark.sql import functions as F

class DataGovernanceAnalyzer:
    def __init__(self, df, spark_session):
        self.df = df
        self.spark = spark_session
        self.total_rows = df.count()
        self.report = {}
        
    def check_nulls(self):
        print("Executing Null Value Detection...")
        null_counts = {}
        null_percentages = {}
        
        # Select and compute null counts for each column
        null_exprs = [F.sum(F.col(c).isNull().cast("int")).alias(c) for c in self.df.columns]
        null_res = self.df.select(*null_exprs).collect()[0].asDict()
        
        for col, count in null_res.items():
            null_counts[col] = count
            null_percentages[col] = (count / self.total_rows) * 100 if self.total_rows > 0 else 0
            
        self.report["null_checks"] = {
            "total_records": self.total_rows,
            "counts": null_counts,
            "percentages": null_percentages
        }
        
    def check_duplicates(self):
        print("Executing Duplicate Record Detection...")
        # Primary Key is Order Item Id
        pk_col = "Order Item Id"
        total_pks = self.df.select(pk_col).count()
        unique_pks = self.df.select(pk_col).distinct().count()
        duplicate_count = total_pks - unique_pks
        duplicate_percentage = (duplicate_count / total_pks) * 100 if total_pks > 0 else 0
        
        self.report["duplicate_checks"] = {
            "primary_key": pk_col,
            "total_records": total_pks,
            "unique_records": unique_pks,
            "duplicate_count": duplicate_count,
            "duplicate_percentage": duplicate_percentage
        }
        
    def check_invalids(self):
        print("Executing Invalid Records Detection...")
        
        # Rule 1: Order Item Quantity should be > 0
        invalid_qty = self.df.filter(F.col("Order Item Quantity") <= 0).count()
        
        # Rule 2: Sales and Order Item Total should be >= 0
        invalid_sales = self.df.filter((F.col("Sales") < 0) | (F.col("Order Item Total") < 0)).count()
        
        # Rule 3: Dates validation (shipping date should be >= order date)
        # First, parse dates using spark functions
        date_df = self.df.withColumn("order_ts", F.to_timestamp(F.col("order date (DateOrders)"), "M/d/yyyy H:mm")) \
                         .withColumn("ship_ts", F.to_timestamp(F.col("shipping date (DateOrders)"), "M/d/yyyy H:mm"))
                         
        chronology_errors = date_df.filter(F.col("ship_ts") < F.col("order_ts")).count()
        
        # Rule 4: Key fields null detection
        key_fields = ["Order Id", "Order Item Id", "Customer Id", "Product Card Id"]
        null_keys = 0
        for k in key_fields:
            null_keys += self.df.filter(F.col(k).isNull()).count()

        self.report["invalid_checks"] = {
            "invalid_quantity_count": invalid_qty,
            "invalid_quantity_percentage": (invalid_qty / self.total_rows) * 100 if self.total_rows > 0 else 0,
            "invalid_sales_count": invalid_sales,
            "invalid_sales_percentage": (invalid_sales / self.total_rows) * 100 if self.total_rows > 0 else 0,
            "date_chronology_errors": chronology_errors,
            "date_chronology_percentage": (chronology_errors / self.total_rows) * 100 if self.total_rows > 0 else 0,
            "null_keys_count": null_keys,
            "null_keys_percentage": (null_keys / (self.total_rows * len(key_fields))) * 100 if self.total_rows > 0 else 0
        }
        
    def calculate_quality_score(self):
        print("Calculating Data Quality Score...")
        
        # Weights for different checks (out of 100)
        # Null rate penalty: -10 * average null rate across all columns
        null_rates = list(self.report["null_checks"]["percentages"].values())
        avg_null_rate = sum(null_rates) / len(null_rates) if null_rates else 0
        null_penalty = min(avg_null_rate * 5, 25) # Max 25 points penalty
        
        # Duplicate penalty: 1 point for every 0.1% duplicate rate
        dup_rate = self.report["duplicate_checks"]["duplicate_percentage"]
        dup_penalty = min(dup_rate * 10, 25) # Max 25 points penalty
        
        # Invalid records penalty: 
        qty_rate = self.report["invalid_checks"]["invalid_quantity_percentage"]
        sales_rate = self.report["invalid_checks"]["invalid_sales_percentage"]
        chrono_rate = self.report["invalid_checks"]["date_chronology_percentage"]
        keys_rate = self.report["invalid_checks"]["null_keys_percentage"]
        
        invalid_penalty = min((qty_rate + sales_rate + chrono_rate + keys_rate * 2) * 10, 50) # Max 50 points penalty
        
        quality_score = max(100 - null_penalty - dup_penalty - invalid_penalty, 0)
        
        self.report["quality_score"] = {
            "overall_score": round(quality_score, 2),
            "null_penalty": round(null_penalty, 2),
            "duplicate_penalty": round(dup_penalty, 2),
            "invalid_penalty": round(invalid_penalty, 2),
            "grade": "A" if quality_score >= 90 else "B" if quality_score >= 80 else "C" if quality_score >= 70 else "D" if quality_score >= 60 else "F"
        }
        
    def generate_report(self, output_dir):
        os.makedirs(output_dir, exist_ok=True)
        json_path = os.path.join(output_dir, "data_quality_report.json")
        md_path = os.path.join(output_dir, "data_quality_report.md")
        
        self.report["timestamp"] = datetime.now().isoformat()
        
        # Save JSON
        with open(json_path, 'w') as f:
            json.dump(self.report, f, indent=4)
            
        # Save Markdown
        score_info = self.report["quality_score"]
        null_info = self.report["null_checks"]
        dup_info = self.report["duplicate_checks"]
        inv_info = self.report["invalid_checks"]
        
        md_content = f"""# Enterprise Data Governance & Quality Report

Generated on: {datetime.now().strftime("%Y-%m-%d %H:%M:%S")}
Overall Status: **{"PASS" if score_info["overall_score"] >= 80 else "WARNING" if score_info["overall_score"] >= 60 else "FAIL"}**

---

## 1. Executive Summary

| Metric | Value | Reference / Detail |
|---|---|---|
| **Data Quality Score** | **{score_info["overall_score"]}/100** | Grade: **{score_info["grade"]}** |
| **Total Ingested Records** | {self.total_rows:,} | Raw CSV records analyzed |
| **Duplicate Records Count** | {dup_info["duplicate_count"]:,} | Duplicates on `{dup_info["primary_key"]}` |
| **Chronological Violations** | {inv_info["date_chronology_errors"]:,} | Shipping date before Order date |
| **Invalid Transaction Metrics** | {inv_info["invalid_quantity_count"] + inv_info["invalid_sales_count"]:,} | Quantity <= 0 or Sales < 0 |

---

## 2. Penalty Deductions Breakdowns
- **Null Values Penalty:** -{score_info["null_penalty"]} points
- **Duplicate Rows Penalty:** -{score_info["duplicate_penalty"]} points
- **Data Integrity & Invalid Values Penalty:** -{score_info["invalid_penalty"]} points

---

## 3. Data Integrity & Validation Rules

| Rule ID | Rule Description | Violations | Percentage | Status |
|---|---|---|---|---|
| **VAL_01** | Primary Key `{dup_info["primary_key"]}` Uniqueness | {dup_info["duplicate_count"]:,} | {dup_info["duplicate_percentage"]:.2f}% | {"PASS" if dup_info["duplicate_percentage"] == 0 else "WARNING"} |
| **VAL_02** | Shipping Date >= Order Date | {inv_info["date_chronology_errors"]:,} | {inv_info["date_chronology_percentage"]:.2f}% | {"PASS" if inv_info["date_chronology_errors"] == 0 else "FAIL"} |
| **VAL_03** | Order Item Quantity > 0 | {inv_info["invalid_quantity_count"]:,} | {inv_info["invalid_quantity_percentage"]:.2f}% | {"PASS" if inv_info["invalid_quantity_count"] == 0 else "FAIL"} |
| **VAL_04** | Net & Gross Sales >= 0 | {inv_info["invalid_sales_count"]:,} | {inv_info["invalid_sales_percentage"]:.2f}% | {"PASS" if inv_info["invalid_sales_count"] == 0 else "FAIL"} |
| **VAL_05** | Essential Key Fields Non-Null | {inv_info["null_keys_count"]:,} | {inv_info["null_keys_percentage"]:.2f}% | {"PASS" if inv_info["null_keys_count"] == 0 else "FAIL"} |

---

## 4. Column-Level Missing Data Analysis (Top 10 Columns by Missing Rate)

| Column Name | Missing Count | Missing Percentage |
|---|---|---|
"""
        
        # Sort columns by null percentage descending
        sorted_nulls = sorted(null_info["percentages"].items(), key=lambda x: x[1], reverse=True)[:10]
        for col, pct in sorted_nulls:
            count = null_info["counts"][col]
            md_content += f"| `{col}` | {count:,} | {pct:.2f}% |\n"
            
        md_content += "\n\n*Note: High missing values in fields like Product Description or Customer Zipcode are common in supply chain sources and should be handled by downstream ETL defaults.*"
        
        with open(md_path, 'w') as f:
            f.write(md_content)
            
        print(f"Data Quality report written to {md_path}")
        return self.report

def run_governance_checks(df, spark_session, output_dir):
    analyzer = DataGovernanceAnalyzer(df, spark_session)
    analyzer.check_nulls()
    analyzer.check_duplicates()
    analyzer.check_invalids()
    analyzer.calculate_quality_score()
    return analyzer.generate_report(output_dir)
