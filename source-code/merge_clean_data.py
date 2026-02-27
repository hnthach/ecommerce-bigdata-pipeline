import pandas as pd

# === 1️⃣ Đọc 2 file sạch ===
tiki = pd.read_csv("tiki_clean.csv")
lazada = pd.read_csv("lazada_clean.csv")

# === 2️⃣ Gộp dữ liệu lại ===
merged = pd.concat([tiki, lazada], ignore_index=True)

# === 3️⃣ Xóa trùng nếu có ===
merged.drop_duplicates(subset=["product_id"], inplace=True)

# === 4️⃣ Xuất ra file hợp nhất ===
merged.to_csv("data/ecommerce_clean.csv", index=False, encoding="utf-8-sig")

print(f"✅ Đã merge xong: {len(merged)} dòng dữ liệu lưu vào ecommerce_clean.csv")
print(merged.head())
