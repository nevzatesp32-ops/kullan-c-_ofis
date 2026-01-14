"""
SQLite WAL dosyalarını temizle ve checkpoint yap
"""
import sqlite3
import os
from pathlib import Path

db_path = r"P:\EVG_data\ictihat"

print("🔒 SQLite veritabanı dosyalarını temizliyorum...")

# Tüm DB dosyalarını recursive olarak bul (klasör yapısı için)
db_files = list(Path(db_path).glob("**/decisions.db"))

for db_file in db_files:
    try:
        # Klasör yapısını göster
        relative_path = db_file.relative_to(Path(db_path))
        print(f"\n📂 İşleniyor: {relative_path}")
        
        # Bağlantı aç
        conn = sqlite3.connect(str(db_file), check_same_thread=False)
        
        # WAL checkpoint yap (WAL dosyalarını birleştir)
        cursor = conn.cursor()
        cursor.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        conn.commit()
        
        # Bağlantıyı kapat
        conn.close()
        
        print(f"   ✓ Checkpoint yapıldı ve bağlantı kapatıldı")
        
        # WAL ve SHM dosyalarını kontrol et
        wal_file = db_file.with_suffix('.db-wal')
        shm_file = db_file.with_suffix('.db-shm')
        
        if wal_file.exists():
            wal_size = wal_file.stat().st_size
            if wal_size > 0:
                print(f"   ⚠ WAL dosyası hala var: {wal_file.name} ({wal_size:,} byte)")
            else:
                print(f"   ✓ WAL dosyası boş, silinebilir")
        
    except Exception as e:
        print(f"   ✗ Hata: {e}")

print("\n✅ Temizlik tamamlandı!")
print("\n💡 Eğer dosyalar hala kilitliyse, bilgisayarı yeniden başlatın.")

