"""
Bir kararın içeriğini kontrol etmek için script
"""
import sqlite3
from pathlib import Path

db_base_path = Path(r"P:\EVG_data\istinaf")

# İlk bulunan veritabanından bir karar al
db_files = list(db_base_path.glob("**/decisions.db"))

if db_files:
    db_path = db_files[0]
    print(f"📂 Veritabanı: {db_path.relative_to(db_base_path)}\n")
    
    conn = sqlite3.connect(str(db_path), check_same_thread=False)
    cursor = conn.cursor()
    
    cursor.execute("SELECT id, url, content FROM decisions LIMIT 1")
    row = cursor.fetchone()
    
    if row:
        decision_id, url, content = row
        print(f"ID: {decision_id}")
        print(f"URL: {url}\n")
        print("=" * 70)
        print("İÇERİK (İlk 2000 karakter - tam başlangıç):")
        print("=" * 70)
        print(repr(content[:2000]))  # repr ile özel karakterleri de göster
        print("\n" + "=" * 70)
        print("İÇERİK (İlk 2000 karakter - normal görünüm):")
        print("=" * 70)
        print(content[:2000])
        print("\n" + "=" * 70)
        print("İÇERİK (Son 500 karakter):")
        print("=" * 70)
        print(content[-500:] if len(content) > 500 else content)
    else:
        print("❌ Karar bulunamadı")
    
    conn.close()
else:
    print("❌ Veritabanı bulunamadı")

