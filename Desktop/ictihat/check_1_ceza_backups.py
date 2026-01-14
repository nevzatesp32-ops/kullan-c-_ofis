"""
1. Ceza Dairesi lokaldeki yedekleri kontrol et
"""
import sys
import os
from pathlib import Path
import sqlite3
from datetime import datetime

# adalet.py'yi import et
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from adalet import YargitayScraperSQLite

def main():
    print("=" * 70)
    print("1. Ceza Dairesi - Lokal Yedek Kontrolü")
    print("=" * 70)
    
    scraper = YargitayScraperSQLite()
    
    # 1. Ceza Dairesi için pCloud path'i oluştur
    temp_decision_data = {
        'metadata': {
            'daire': '1. Ceza Dairesi'
        }
    }
    pcloud_path = scraper.get_pcloud_path(temp_decision_data)
    
    # Local temp path
    local_db_path = scraper.get_temp_db_path(pcloud_path)
    
    # Yedek klasörünü bul
    backup_dir = local_db_path.parent / "backups"
    print(f"\n📁 Yedek Klasörü: {backup_dir}")
    
    if not backup_dir.exists():
        print(f"❌ Yedek klasörü bulunamadı")
        return
    
    # Yedek dosyalarını bul
    backup_files = list(backup_dir.glob(f"{local_db_path.stem}_backup_*.db"))
    
    if not backup_files:
        print(f"❌ Yedek dosyası bulunamadı")
        return
    
    print(f"\n📊 Bulunan yedek sayısı: {len(backup_files)}")
    print("\n" + "-" * 70)
    
    # Her yedeği kontrol et ve bilgilerini göster
    backup_info = []
    
    for backup in backup_files:
        try:
            # Dosya bilgileri
            file_size = backup.stat().st_size / (1024 * 1024)  # MB
            mtime = backup.stat().st_mtime
            mtime_str = datetime.fromtimestamp(mtime).strftime("%Y-%m-%d %H:%M:%S")
            
            # Veritabanını aç ve karar sayısını kontrol et
            conn = sqlite3.connect(f'file:{backup}?mode=ro', uri=True, timeout=5)
            cursor = conn.cursor()
            cursor.execute("SELECT COUNT(*) FROM decisions")
            count = cursor.fetchone()[0]
            conn.close()
            
            backup_info.append({
                'path': backup,
                'name': backup.name,
                'count': count,
                'size': file_size,
                'mtime': mtime,
                'mtime_str': mtime_str
            })
            
        except Exception as e:
            print(f"  ⚠ {backup.name}: Okunamadı - {e}")
    
    # Karar sayısına göre sırala (en çok karar sayısına sahip olan en üstte)
    backup_info.sort(key=lambda x: (x['count'], x['mtime']), reverse=True)
    
    # Tüm yedekleri göster
    print("\n📋 Tüm Yedekler:")
    for i, info in enumerate(backup_info, 1):
        print(f"\n  [{i}] {info['name']}")
        print(f"      └─ Karar Sayısı: {info['count']:,}")
        print(f"      └─ Dosya Boyutu: {info['size']:.2f} MB")
        print(f"      └─ Değiştirilme: {info['mtime_str']}")
    
    # En güncel yedeği göster (en çok karar sayısına sahip)
    if backup_info:
        best = backup_info[0]
        print("\n" + "=" * 70)
        print("🏆 EN GÜNCEL YEDEK (En Çok Karar Sayısına Sahip):")
        print("=" * 70)
        print(f"📁 Dosya: {best['name']}")
        print(f"📊 Karar Sayısı: {best['count']:,}")
        print(f"💾 Dosya Boyutu: {best['size']:.2f} MB")
        print(f"📅 Değiştirilme: {best['mtime_str']}")
        print("=" * 70)
    
    print(f"\n✅ Kontrol tamamlandı")

if __name__ == "__main__":
    main()

