"""Belirli bir yedek dosyasını kontrol et"""
from pathlib import Path
import sqlite3
import tempfile

backup_name = "decisions_backup_20251220_154425.db"

temp_base = Path(tempfile.gettempdir()) / "adalet_pcloud"
backup_dir = temp_base / "EVG_data" / "adalet" / "Yargıtay" / "1. Hukuk Dairesi" / "backups"
backup_file = backup_dir / backup_name

print(f"Dosya: {backup_file}")
print(f"Var mı: {backup_file.exists()}")

if backup_file.exists():
    try:
        conn = sqlite3.connect(f'file:{backup_file}?mode=ro', uri=True, timeout=5)
        cursor = conn.cursor()
        
        cursor.execute("SELECT COUNT(*) FROM decisions")
        count = cursor.fetchone()[0]
        
        cursor.execute("PRAGMA integrity_check")
        integrity = cursor.fetchone()[0]
        
        file_size = backup_file.stat().st_size / (1024 * 1024)
        
        print(f"\n📊 Sonuçlar:")
        print(f"  └─ Karar Sayısı: {count:,}")
        print(f"  └─ Dosya Boyutu: {file_size:.2f} MB")
        print(f"  └─ Bütünlük: {'✅ OK' if integrity == 'ok' else '❌ ' + integrity}")
        
        conn.close()
    except Exception as e:
        print(f"❌ Hata: {e}")
else:
    print("❌ Dosya bulunamadı")

