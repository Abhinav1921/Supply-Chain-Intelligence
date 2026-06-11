# Enterprise Data Governance & Quality Report

Generated on: 2026-06-12 02:18:29
Overall Status: **PASS**

---

## 1. Executive Summary

| Metric | Value | Reference / Detail |
|---|---|---|
| **Data Quality Score** | **82.43/100** | Grade: **B** |
| **Total Ingested Records** | 180,519 | Raw CSV records analyzed |
| **Duplicate Records Count** | 0 | Duplicates on `Order Item Id` |
| **Chronological Violations** | 0 | Shipping date before Order date |
| **Invalid Transaction Metrics** | 0 | Quantity <= 0 or Sales < 0 |

---

## 2. Penalty Deductions Breakdowns
- **Null Values Penalty:** -17.57 points
- **Duplicate Rows Penalty:** -0.0 points
- **Data Integrity & Invalid Values Penalty:** -0.0 points

---

## 3. Data Integrity & Validation Rules

| Rule ID | Rule Description | Violations | Percentage | Status |
|---|---|---|---|---|
| **VAL_01** | Primary Key `Order Item Id` Uniqueness | 0 | 0.00% | PASS |
| **VAL_02** | Shipping Date >= Order Date | 0 | 0.00% | PASS |
| **VAL_03** | Order Item Quantity > 0 | 0 | 0.00% | PASS |
| **VAL_04** | Net & Gross Sales >= 0 | 0 | 0.00% | PASS |
| **VAL_05** | Essential Key Fields Non-Null | 0 | 0.00% | PASS |

---

## 4. Column-Level Missing Data Analysis (Top 10 Columns by Missing Rate)

| Column Name | Missing Count | Missing Percentage |
|---|---|---|
| `Product Description` | 180,519 | 100.00% |
| `Order Zipcode` | 155,679 | 86.24% |
| `Customer Lname` | 8 | 0.00% |
| `Customer Zipcode` | 3 | 0.00% |
| `Type` | 0 | 0.00% |
| `Days for shipping (real)` | 0 | 0.00% |
| `Days for shipment (scheduled)` | 0 | 0.00% |
| `Benefit per order` | 0 | 0.00% |
| `Sales per customer` | 0 | 0.00% |
| `Delivery Status` | 0 | 0.00% |


*Note: High missing values in fields like Product Description or Customer Zipcode are common in supply chain sources and should be handled by downstream ETL defaults.*