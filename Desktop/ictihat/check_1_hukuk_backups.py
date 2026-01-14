"""
1. Hukuk Dairesi lokal yedeklerini kontrol et
"""
from pathlib import Path
import sqlite3
from datetime import datetime
import tempfile

def main():
    print("=" * 70)
    print("1. Hukuk Dairesi Lokal Yedek Kontrolü")
    print("=" * 70)
    
    # Temp klasörünü bul
    temp_base = Path(tempfile.gettempdir()) / "adalet_pcloud"
    
    # 1. Hukuk Dairesi için path
    local_db_path = temp_base / "EVG_data" / "adalet" / "Yargıtay" / "1. Hukuk Dairesi" / "decisions.db"
    
    print(f"\n📁 Local Path: {local_db_path}")
    
    # Yedek klasörünü bul
    backup_dir = local_db_path.parent / "backups"
    
    if not backup_dir.exists():
        print(f"\n❌ Yedek klasörü bulunamadı: {backup_dir}")
        return
    
    # Tüm yedek dosyalarını bul
    backups = list(backup_dir.glob(f"{local_db_path.stem}_backup_*.db"))
    
    if not backups:
        print(f"\n❌ Yedek dosyası bulunamadı")
        return
    
    print(f"\n📋 Bulunan Yedek Dosyaları: {len(backups)} adet\n")
    
    # Yedekleri tarih ve karar sayısına göre sırala
    backup_info = []
    for backup in backups:
        try:
            # Dosya tarihini al
            backup_mtime = backup.stat().st_mtime
            backup_size = backup.stat().st_size / (1024 * 1024)  # MB
            
            # Veritabanını test et
            test_conn = sqlite3.connect(f'file:{backup}?mode=ro', uri=True, timeout=5)
            test_cursor = test_conn.cursor()
            
            # Karar sayısını al
            test_cursor.execute("SELECT COUNT(*) FROM decisions")
            count = test_cursor.fetchone()[0]
            
            # Bütünlük kontrolü
            test_cursor.execute("PRAGMA integrity_check")
            integrity_result = test_cursor.fetchone()
            is_ok = integrity_result and integrity_result[0] == 'ok'
            
            test_conn.close()
            
            backup_info.append({
                'path': backup,
                'name': backup.name,
                'mtime': backup_mtime,
                'size': backup_size,
                'count': count,
                'is_ok': is_ok
            })
        except Exception as e:
            print(f"  ✗ {backup.name}: Bozuk veya okunamadı - {e}")
            backup_info.append({
                'path': backup,
                'name': backup.name,
                'mtime': backup.stat().st_mtime if backup.exists() else 0,
                'size': backup.stat().st_size / (1024 * 1024) if backup.exists() else 0,
                'count': 0,
                'is_ok': False,
                'error': str(e)
            })
    
    # Tarihe göre sırala (en güncel önce)
    backup_info.sort(key=lambda x: x['mtime'], reverse=True)
    
    # En güncel yedeği bul
    if backup_info:
        latest_backup = backup_info[0]
        
        print(f"📊 Yedek Dosyaları (Tarihe göre sıralı):\n")
        for i, info in enumerate(backup_info, 1):
            status = "✅ OK" if info['is_ok'] else "❌ BOZUK"
            mtime_str = datetime.fromtimestamp(info['mtime']).strftime("%Y-%m-%d %H:%M:%S")
            
            marker = " ⭐ EN GÜNCEL" if i == 1 else ""
            print(f"  {i}. {info['name']}")
            print(f"     └─ Tarih: {mtime_str}{marker}")
            print(f"     └─ Boyut: {info['size']:.2f} MB")
            print(f"     └─ Karar Sayısı: {info['count']:,}")
            print(f"     └─ Durum: {status}")
            if 'error' in info:
                print(f"     └─ Hata: {info['error']}")
            print()
        
        print(f"\n{'='*70}")
        print(f"📌 EN GÜNCEL YEDEK ÖZETİ:")
        print(f"{'='*70}")
        print(f"  └─ Dosya: {latest_backup['name']}")
        mtime_str = datetime.fromtimestamp(latest_backup['mtime']).strftime("%Y-%m-%d %H:%M:%S")
        print(f"  └─ Tarih: {mtime_str}")
        print(f"  └─ Boyut: {latest_backup['size']:.2f} MB")
        print(f"  └─ Karar Sayısı: {latest_backup['count']:,}")
        if latest_backup['is_ok']:
            print(f"  └─ Durum: ✅ SAĞLAM")
        else:
            print(f"  └─ Durum: ❌ BOZUK")
            if 'error' in latest_backup:
                print(f"  └─ Hata: {latest_backup['error']}")
        
        # En çok karar sayısına sahip yedeği bul
        best_backup = max(backup_info, key=lambda x: x['count'])
        if best_backup != latest_backup:
            print(f"\n📊 EN ÇOK KARAR SAYISINA SAHİP YEDEK:")
            print(f"  └─ Dosya: {best_backup['name']}")
            mtime_str = datetime.fromtimestamp(best_backup['mtime']).strftime("%Y-%m-%d %H:%M:%S")
            print(f"  └─ Tarih: {mtime_str}")
            print(f"  └─ Karar Sayısı: {best_backup['count']:,}")
            print(f"  └─ Durum: {'✅ SAĞLAM' if best_backup['is_ok'] else '❌ BOZUK'}")
        
        print(f"\n✅ Kontrol tamamlandı")
    else:
        print(f"\n❌ Geçerli yedek dosyası bulunamadı")

if __name__ == "__main__":
    main()
