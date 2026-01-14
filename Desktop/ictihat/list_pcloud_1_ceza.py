"""
pCloud'taki 1. Ceza Dairesi klasöründeki tüm dosyaları listele
"""
import sys
import os
from pathlib import Path
import requests

# adalet.py'yi import et
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from adalet import YargitayScraperSQLite

def main():
    print("=" * 70)
    print("pCloud'taki 1. Ceza Dairesi Dosyaları")
    print("=" * 70)
    
    scraper = YargitayScraperSQLite()
    
    # 1. Ceza Dairesi için pCloud path'i oluştur
    temp_decision_data = {
        'metadata': {
            'daire': '1. Ceza Dairesi'
        }
    }
    pcloud_path = scraper.get_pcloud_path(temp_decision_data)
    
    # Klasör path'i
    folder_path = '/'.join(pcloud_path.split('/')[:-1])
    
    print(f"\n📁 pCloud Klasör Path: {folder_path}")
    
    if not scraper.pcloud_enabled:
        print(f"❌ pCloud devre dışı")
        return
    
    # pCloud'a login ol
    if not scraper.pcloud_auth_token:
        if not scraper.pcloud_login():
            print(f"❌ pCloud'a giriş yapılamadı")
            return
    
    # Klasör ID'sini al
    folder_id = scraper.pcloud_ensure_folder(folder_path)
    if not folder_id:
        print(f"❌ Klasör bulunamadı veya oluşturulamadı")
        return
    
    # Klasör içeriğini listele
    print(f"\n📋 Klasör içeriği listeleniyor...")
    try:
        response = requests.get(
            f"{scraper.pcloud_api_url}/listfolder",
            params={
                'auth': scraper.pcloud_auth_token,
                'folderid': folder_id
            },
            timeout=30
        )
        
        if response.status_code == 200:
            data = response.json()
            if data.get('result') == 0:
                contents = data.get('metadata', {}).get('contents', [])
                
                if not contents:
                    print(f"  ℹ️  Klasör boş")
                else:
                    print(f"\n📁 Bulunan Dosyalar ({len(contents)} adet):\n")
                    for item in contents:
                        name = item.get('name', '')
                        is_folder = item.get('isfolder', 0) == 1
                        size = item.get('size', 0)
                        modified = item.get('modified', '')
                        
                        if is_folder:
                            print(f"  📂 {name}/")
                        else:
                            size_mb = size / (1024 * 1024)
                            print(f"  📄 {name}")
                            print(f"     └─ Boyut: {size_mb:.2f} MB")
                            if modified:
                                print(f"     └─ Değiştirilme: {modified}")
                            print()
            else:
                print(f"❌ pCloud API hatası: {data.get('error', 'Bilinmeyen hata')}")
        else:
            print(f"❌ HTTP hatası: {response.status_code}")
    except Exception as e:
        print(f"❌ Hata: {e}")
        import traceback
        traceback.print_exc()

if __name__ == "__main__":
    main()

