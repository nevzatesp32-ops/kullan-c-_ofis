"""
Tüm dairelerin lokaldeki yedeklerini kontrol et ve en çok karar sayısına sahip olanı bul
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
    print("Tüm Daireler - Lokal Yedek Kontrolü")
    print("=" * 70)
    
    scraper = YargitayScraperSQLite()
    
    # Base temp dizini
    temp_base = Path(scraper.temp_dir) / "adalet_pcloud" / "EVG_data" / "adalet" / "Yargıtay"
    
    print(f"\n📁 Yedek Klasörü Base Path: {temp_base}")
    
    if not temp_base.exists():
        print(f"❌ Base klasör bulunamadı")
        return
    
    # Tüm daire klasörlerini bul
    all_backups = []
    
    # Tüm alt klasörleri tara
    for daire_dir in temp_base.iterdir():
        if not daire_dir.is_dir():
            continue
        
        backup_dir = daire_dir / "backups"
        if not backup_dir.exists():
            continue
        
        # Bu daire için yedek dosyalarını bul
        backup_files = list(backup_dir.glob("decisions_backup_*.db"))
        
        if not backup_files:
            continue
        
        daire_name = daire_dir.name
        print(f"\n📂 {daire_name}: {len(backup_files)} yedek bulundu")
        
        # Her yedeği kontrol et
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
                
                all_backups.append({
                    'daire': daire_name,
                    'path': backup,
                    'name': backup.name,
                    'count': count,
                    'size': file_size,
                    'mtime': mtime,
                    'mtime_str': mtime_str
                })
                
                print(f"  ✓ {backup.name}: {count:,} karar")
                
            except Exception as e:
                print(f"  ⚠ {backup.name}: Okunamadı - {e}")
    
    if not all_backups:
        print("\n❌ Hiç yedek dosyası bulunamadı")
        return
    
    # Karar sayısına göre sırala (en çok karar sayısına sahip olan en üstte)
    all_backups.sort(key=lambda x: (x['count'], x['mtime']), reverse=True)
    
    print("\n" + "=" * 70)
    print("📊 TÜM YEDEKLER (Karar Sayısına Göre Sıralı):")
    print("=" * 70)
    
    for i, info in enumerate(all_backups, 1):
        print(f"\n[{i}] {info['daire']}")
        print(f"    📁 Dosya: {info['name']}")
        print(f"    📊 Karar Sayısı: {info['count']:,}")
        print(f"    💾 Dosya Boyutu: {info['size']:.2f} MB")
        print(f"    📅 Değiştirilme: {info['mtime_str']}")
    
    # En çok karar sayısına sahip yedeği göster
    if all_backups:
        best = all_backups[0]
        print("\n" + "=" * 70)
        print("🏆 EN ÇOK KARAR SAYISINA SAHİP YEDEK:")
        print("=" * 70)
        print(f"📂 Daire: {best['daire']}")
        print(f"📁 Dosya: {best['name']}")
        print(f"📊 Karar Sayısı: {best['count']:,}")
        print(f"💾 Dosya Boyutu: {best['size']:.2f} MB")
        print(f"📅 Değiştirilme: {best['mtime_str']}")
        print(f"📍 Tam Yol: {best['path']}")
        print("=" * 70)
        
        # İstatistikler
        total_backups = len(all_backups)
        total_decisions = sum(b['count'] for b in all_backups)
        avg_decisions = total_decisions / total_backups if total_backups > 0 else 0
        
        print(f"\n📈 İSTATİSTİKLER:")
        print(f"   └─ Toplam Yedek Sayısı: {total_backups}")
        print(f"   └─ Toplam Karar Sayısı: {total_decisions:,}")
        print(f"   └─ Ortalama Karar Sayısı: {avg_decisions:,.0f}")
        print(f"   └─ En Az Karar Sayısı: {min(b['count'] for b in all_backups):,}")
        print(f"   └─ En Çok Karar Sayısı: {max(b['count'] for b in all_backups):,}")
    
    print(f"\n✅ Kontrol tamamlandı")

if __name__ == "__main__":
    main()

