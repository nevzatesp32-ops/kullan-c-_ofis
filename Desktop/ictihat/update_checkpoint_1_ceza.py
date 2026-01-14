"""
1. Ceza Dairesi için checkpoint sayfa numarasını 2209 yap
"""
import json
import sys
import os
from pathlib import Path

# adalet.py'yi import et
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from adalet import YargitayScraperSQLite

def main():
    print("=" * 70)
    print("1. Ceza Dairesi Checkpoint Güncelleme")
    print("=" * 70)
    
    scraper = YargitayScraperSQLite()
    
    # Checkpoint dosyası yolları
    checkpoint_name = "adaletcheckpoint.json"
    local_checkpoint = Path(scraper.temp_dir) / "adaletcheckpoint" / checkpoint_name
    pcloud_checkpoint_path = f"{scraper.pcloud_checkpoint_path}/{checkpoint_name}"
    
    # Checkpoint prefix
    checkpoint_prefix = "1._ceza_dairesi"
    
    print(f"\n📁 Lokal Checkpoint: {local_checkpoint}")
    print(f"📁 pCloud Checkpoint: {pcloud_checkpoint_path}")
    print(f"📌 Checkpoint Prefix: {checkpoint_prefix}")
    
    # pCloud'dan checkpoint'i indir (eğer local'de yoksa veya güncel değilse)
    if scraper.pcloud_enabled:
        if not local_checkpoint.exists():
            print(f"\n🔄 pCloud'dan checkpoint indiriliyor...")
            downloaded = scraper.pcloud_download_checkpoint(checkpoint_name)
            if downloaded and downloaded.exists():
                local_checkpoint = downloaded
                print(f"✅ Checkpoint pCloud'dan indirildi")
            else:
                print(f"⚠️  pCloud'dan checkpoint indirilemedi, local dosya kullanılacak")
        else:
            print(f"\n✅ Lokal checkpoint bulundu")
    
    if not local_checkpoint.exists():
        print(f"\n❌ Checkpoint dosyası bulunamadı!")
        return
    
    # Checkpoint'i oku
    print(f"\n📖 Checkpoint okunuyor...")
    try:
        with open(local_checkpoint, 'r', encoding='utf-8') as f:
            checkpoint_data = json.load(f)
    except Exception as e:
        print(f"❌ Checkpoint okuma hatası: {e}")
        return
    
    # mahkemeler dictionary'sini kontrol et
    if 'mahkemeler' not in checkpoint_data:
        checkpoint_data['mahkemeler'] = {}
        print(f"ℹ️  'mahkemeler' dictionary'si oluşturuldu")
    
    # 1. Ceza Dairesi checkpoint'ini kontrol et
    if checkpoint_prefix not in checkpoint_data['mahkemeler']:
        checkpoint_data['mahkemeler'][checkpoint_prefix] = {}
        print(f"ℹ️  '{checkpoint_prefix}' checkpoint'i oluşturuldu")
    
    # Mevcut değerleri göster
    current_page = checkpoint_data['mahkemeler'][checkpoint_prefix].get('last_page', 'Yok')
    print(f"\n📊 Mevcut Durum:")
    print(f"   └─ last_page: {current_page}")
    
    # Sayfa numarasını 2209 yap
    checkpoint_data['mahkemeler'][checkpoint_prefix]['last_page'] = 2209
    print(f"\n🔄 Güncelleme:")
    print(f"   └─ last_page: {current_page} -> 2209")
    
    # Lokal checkpoint'i kaydet
    print(f"\n💾 Lokal checkpoint kaydediliyor...")
    try:
        local_checkpoint.parent.mkdir(parents=True, exist_ok=True)
        with open(local_checkpoint, 'w', encoding='utf-8') as f:
            json.dump(checkpoint_data, f, ensure_ascii=False, indent=2)
        print(f"✅ Lokal checkpoint kaydedildi")
    except Exception as e:
        print(f"❌ Lokal checkpoint kaydetme hatası: {e}")
        return
    
    # pCloud'a yükle
    if scraper.pcloud_enabled:
        print(f"\n☁️  pCloud'a yükleniyor...")
        try:
            success = scraper.pcloud_upload_file(local_checkpoint, pcloud_checkpoint_path)
            if success:
                print(f"✅ pCloud checkpoint güncellendi")
            else:
                print(f"⚠️  pCloud'a yükleme başarısız")
        except Exception as e:
            print(f"❌ pCloud yükleme hatası: {e}")
    
    print(f"\n✅ Güncelleme tamamlandı!")
    print(f"📌 1. Ceza Dairesi için last_page: 2209")

if __name__ == "__main__":
    main()

