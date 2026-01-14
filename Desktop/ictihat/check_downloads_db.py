"""
Downloads klasöründeki decisions (3).db dosyasını kontrol et
"""
import sqlite3
from pathlib import Path

def main():
    db_path = Path(r'C:\Users\HP\Downloads\decisions (3).db')
    
    if not db_path.exists():
        print(f"❌ Dosya bulunamadı: {db_path}")
        return
    
    try:
        conn = sqlite3.connect(str(db_path))
        cursor = conn.cursor()
        
        # Karar sayısını al
        cursor.execute("SELECT COUNT(*) FROM decisions")
        count = cursor.fetchone()[0]
        
        # Min/Max ID
        cursor.execute("SELECT MIN(id), MAX(id) FROM decisions WHERE id IS NOT NULL")
        min_max = cursor.fetchone()
        
        # URL sayısı
        cursor.execute("SELECT COUNT(DISTINCT url) FROM decisions")
        url_count = cursor.fetchone()[0]
        
        # Tablolar
        cursor.execute("SELECT name FROM sqlite_master WHERE type='table'")
        tables = [row[0] for row in cursor.fetchall()]
        
        # Bütünlük kontrolü
        cursor.execute("PRAGMA integrity_check")
        integrity = cursor.fetchone()[0]
        
        # Dosya boyutu
        file_size = db_path.stat().st_size / (1024 * 1024)
        
        print("=" * 70)
        print("Downloads Klasöründeki Veritabanı Kontrolü")
        print("=" * 70)
        print(f"\n📊 Veritabanı İstatistikleri:")
        print(f"   └─ Dosya: {db_path.name}")
        print(f"   └─ Dosya Boyutu: {file_size:.2f} MB")
        print(f"   └─ Toplam Karar Sayısı: {count:,}")
        if min_max[0]:
            print(f"   └─ En Eski Karar ID: {min_max[0]}")
            print(f"   └─ En Yeni Karar ID: {min_max[1]}")
        print(f"   └─ Benzersiz URL Sayısı: {url_count:,}")
        print(f"   └─ Tablolar: {', '.join(tables)}")
        if integrity == 'ok':
            print(f"   └─ Veritabanı Bütünlüğü: ✅ OK")
        else:
            print(f"   └─ Veritabanı Bütünlüğü: ⚠️  {integrity}")
        
        conn.close()
        print(f"\n✅ Kontrol tamamlandı")
        
    except Exception as e:
        print(f"❌ Hata: {e}")
        import traceback
        traceback.print_exc()

if __name__ == "__main__":
    main()

