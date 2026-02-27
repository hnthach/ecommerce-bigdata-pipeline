import pandas as pd
import numpy as np
import re

# === 1️⃣ Đọc file Lazada gốc (giống kiểu Tiki) ===
with open("data/lazada_all_products_2025-10-23.json", "r", encoding="utf-8") as f:
    df = pd.read_json(f)

# === 2️⃣ Chuẩn hóa tên cột & đổi tên cho thống nhất ===
df.columns = df.columns.str.lower().str.strip()
if "discount_percent" in df.columns:
    df = df.rename(columns={"discount_percent": "discount"})

# === 3️⃣ Làm sạch brand, rating ===
df["brand"] = df["brand"].fillna("Unknown").astype(str).str.strip()
df["rating"] = pd.to_numeric(df["rating"], errors="coerce").fillna(0)

# === 4️⃣ Chuẩn hóa sold_quantity ===
def parse_sold(value):
    """Chuẩn hóa sold_quantity: '1.3K sold' → 1300, '21 sold' → 21"""
    if pd.isna(value) or str(value).strip() == "":
        return 0
    value = str(value).lower().replace("sold", "").strip()
    if "k" in value:
        try:
            return int(float(value.replace("k", "")) * 1000)
        except:
            return 0
    try:
        return int(float(value))
    except:
        return 0

df["sold_quantity"] = df["sold_quantity"].apply(parse_sold).astype(int)

# === 5️⃣ Chuẩn hóa giá trị numeric ===
df["price"] = pd.to_numeric(df["price"], errors="coerce")
df["original_price"] = pd.to_numeric(df["original_price"], errors="coerce").fillna(0)
df.loc[df["original_price"] == 0, "original_price"] = df["price"]

# === 6️⃣ Nếu discount bị thiếu, tính lại ===
if "discount" not in df.columns:
    df["discount"] = df["original_price"] - df["price"]
else:
    df["discount"] = pd.to_numeric(df["discount"], errors="coerce").fillna(0)
    if (df["discount"] == 0).all():
        df["discount"] = df["original_price"] - df["price"]

# === 7️⃣ Làm sạch cột name tương tự Tiki ===
def clean_text(text: str) -> str:
    if pd.isna(text):
        return ""
    text = str(text)
    text = re.sub(r"[\n\r\t]+", " ", text)
    text = text.replace("|", "-").replace('"', "'")
    text = re.sub(r"[\x00-\x1f\x7f]", " ", text)
    text = re.sub(r"\s+", " ", text).strip()
    return text[:490]

df["name"] = df["name"].astype(str).apply(clean_text)

# === 8️⃣ Chuẩn hóa category và date ===
df["category"] = df["category"].astype(str).str.strip().str.title()
df["date"] = pd.to_datetime(df["date"], errors="coerce").dt.strftime("%Y-%m-%d")

# === 9️⃣ Giữ lại cột cần thiết ===
columns_final = [
    "product_id", "name", "brand", "category",
    "price", "original_price", "discount",
    "sold_quantity", "rating", "platform", "date", "url"
]
df = df[[col for col in columns_final if col in df.columns]]

# === 🔟 Loại dòng lỗi và trùng ===
df = df.drop_duplicates(subset=["product_id"])
df = df.dropna(subset=["price", "name"])
df = df[df["price"] > 10000]  # loại giá lỗi nhỏ

# === ✅ Xuất ra CSV sạch (giống Tiki) ===
df.to_csv("lazada_clean.csv", index=False, encoding="utf-8-sig")

print(f"✅ Đã làm sạch {len(df)} dòng dữ liệu, lưu vào lazada_clean.csv")
