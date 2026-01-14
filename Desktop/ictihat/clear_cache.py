"""
Yargıtay Scraper - Cache Temizleme Scripti
URL cache'ini ve indirilen veritabanı dosyalarını temizler
pCloud'dan checkpoint'i de siler
"""
import shutil
from pathlib import Path
import tempfile
import requests
import hashlib
import os

# .env.local dosyasını oku
def load_env_from_file(env_file_path: str):
    """Evg uygulaması klasöründeki .env.local dosyasını oku"""
    env_vars = {}
    if os.path.exists(env_file_path):
        try:
            with open(env_file_path, 'r', encoding='utf-8') as f:
                for line in f:
                    line = line.strip()
                    if not line or line.startswith('#'):
                        continue
                    if '=' in line:
                        key, value = line.split('=', 1)
                        key = key.strip()
                        value = value.strip().strip('"').strip("'")
                        env_vars[key] = value
        except Exception as e:
            print(f"   ⚠ .env.local dosyası okunamadı: {e}")
    return env_vars

def get_env_var(key: str, default: str = '') -> str:
    """Environment variable oku (.env.local veya system env)"""
    env_vars = load_env_from_file(r"C:\Users\HP\Desktop\Evg uygulaması\.env.local")
    return os.getenv(key, env_vars.get(key, default))

def pcloud_delete_checkpoint(checkpoint_name: str = "checkpoint_global.json") -> bool:
    """pCloud'dan checkpoint dosyasını sil"""
    pcloud_enabled = get_env_var('PCLOUD_ENABLED', 'true').lower() == 'true'
    if not pcloud_enabled:
        print("ℹ️  pCloud devre dışı, pCloud'dan checkpoint silinmeyecek")
        return False
    
    pcloud_email = get_env_var('PCLOUD_EMAIL', '')
    pcloud_password = get_env_var('PCLOUD_PASSWORD', '')
    pcloud_data_center = get_env_var('PCLOUD_DATA_CENTER', 'eu')
    pcloud_checkpoint_path = 'EVG_data/yargitay/checkpoints'
    pcloud_api_url = 'https://eapi.pcloud.com' if pcloud_data_center == 'eu' else 'https://api.pcloud.com'
    
    if not pcloud_email or not pcloud_password:
        print("⚠ pCloud email/password bulunamadı, pCloud'dan checkpoint silinmeyecek")
        return False
    
    try:
        # Login
        digest_response = requests.get(f"{pcloud_api_url}/getdigest", timeout=30)
        if digest_response.status_code != 200:
            print("⚠ pCloud digest alınamadı")
            return False
        
        digest_data = digest_response.json()
        if digest_data.get('result') != 0:
            print("⚠ pCloud digest hatası")
            return False
        
        digest = digest_data.get('digest')
        if not digest:
            print("⚠ pCloud digest bulunamadı")
            return False
        
        email_lower = pcloud_email.lower()
        email_hash = hashlib.sha1(email_lower.encode('utf-8')).hexdigest()
        password_digest = hashlib.sha1(
            (pcloud_password + email_hash + digest).encode('utf-8')
        ).hexdigest()
        
        login_response = requests.get(
            f"{pcloud_api_url}/userinfo",
            params={
                'getauth': '1',
                'logout': '1',
                'username': pcloud_email,
                'digest': digest,
                'passworddigest': password_digest,
                'authexpire': '31536000'
            },
            timeout=30
        )
        
        if login_response.status_code != 200:
            print("⚠ pCloud login hatası")
            return False
        
        login_data = login_response.json()
        if login_data.get('result') != 0:
            print("⚠ pCloud login başarısız")
            return False
        
        auth_token = login_data.get('auth')
        if not auth_token:
            print("⚠ pCloud auth token alınamadı")
            return False
        
        # Klasör yolunu ve dosya adını ayır
        pcloud_path = f"{pcloud_checkpoint_path}/{checkpoint_name}"
        path_parts = pcloud_path.split('/')
        file_name = path_parts[-1]
        folder_path = '/'.join(path_parts[:-1])
        
        # Klasör ID'sini bul
        folder_id = None
        current_path = ''
        for part in folder_path.split('/'):
            if not part:
                continue
            current_path = f"{current_path}/{part}" if current_path else part
            
            list_response = requests.get(
                f"{pcloud_api_url}/listfolder",
                params={'auth': auth_token, 'path': current_path},
                timeout=30
            )
            
            if list_response.status_code != 200:
                print(f"⚠ Klasör bulunamadı: {current_path}")
                return False
            
            list_data = list_response.json()
            if list_data.get('result') != 0:
                print(f"⚠ Klasör listesi alınamadı: {current_path}")
                return False
            
            metadata = list_data.get('metadata', {})
            if metadata.get('isfolder') == 1:
                folder_id = metadata.get('folderid')
            else:
                print(f"⚠ Klasör değil: {current_path}")
                return False
        
        if folder_id is None:
            print("⚠ Klasör ID bulunamadı")
            return False
        
        # Dosyayı bul
        list_response = requests.get(
            f"{pcloud_api_url}/listfolder",
            params={'auth': auth_token, 'folderid': folder_id},
            timeout=30
        )
        
        if list_response.status_code != 200:
            print("⚠ Dosya listesi alınamadı")
            return False
        
        list_data = list_response.json()
        if list_data.get('result') != 0:
            print("⚠ Dosya listesi hatası")
            return False
        
        contents = list_data.get('metadata', {}).get('contents', [])
        file_found = None
        for item in contents:
            if item.get('name') == file_name and item.get('isfolder', 0) == 0:
                file_found = item
                break
        
        if not file_found:
            print(f"ℹ️  Checkpoint dosyası pCloud'da bulunamadı: {checkpoint_name}")
            return False
        
        file_id = file_found.get('fileid')
        
        # Dosyayı sil
        delete_response = requests.get(
            f"{pcloud_api_url}/deletefile",
            params={'auth': auth_token, 'fileid': file_id},
            timeout=30
        )
        
        if delete_response.status_code != 200:
            print("⚠ Dosya silme isteği başarısız")
            return False
        
        delete_data = delete_response.json()
        if delete_data.get('result') != 0:
            error_msg = delete_data.get('error', 'Bilinmeyen hata')
            print(f"⚠ pCloud'dan checkpoint silme hatası: {error_msg}")
            return False
        
        print(f"✅ pCloud'dan checkpoint silindi: {checkpoint_name}")
        return True
        
    except Exception as e:
        print(f"⚠ pCloud'dan checkpoint silme hatası: {e}")
        return False

def clear_yargitay_cache():
    """URL cache'ini ve indirilen veritabanı dosyalarını temizle"""
    temp_dir = tempfile.gettempdir()
    
    # İndirilen veritabanı dosyalarını temizle
    temp_db_dir = Path(temp_dir) / "yargitay_pcloud"
    if temp_db_dir.exists():
        try:
            shutil.rmtree(temp_db_dir)
            print(f"✅ İndirilen veritabanı dosyaları temizlendi: {temp_db_dir}")
        except Exception as e:
            print(f"⚠ Veritabanı dosyaları temizlenirken hata: {e}")
    else:
        print(f"ℹ️  Veritabanı dosyaları bulunamadı: {temp_db_dir}")
    
    # Checkpoint dosyalarını temizle (local)
    temp_checkpoint_dir = Path(temp_dir) / "yargitay_checkpoints"
    if temp_checkpoint_dir.exists():
        try:
            shutil.rmtree(temp_checkpoint_dir)
            print(f"✅ Local checkpoint dosyaları temizlendi: {temp_checkpoint_dir}")
        except Exception as e:
            print(f"⚠ Checkpoint dosyaları temizlenirken hata: {e}")
    else:
        print(f"ℹ️  Local checkpoint dosyaları bulunamadı: {temp_checkpoint_dir}")
    
    # pCloud'dan checkpoint'i sil
    print("\n📌 pCloud'dan checkpoint siliniyor...")
    pcloud_delete_checkpoint("checkpoint_global.json")
    
    print("\n✅ Cache ve checkpoint temizleme tamamlandı!")

if __name__ == "__main__":
    print("=" * 50)
    print("Yargıtay Scraper - Cache Temizleme")
    print("=" * 50)
    print("\n⚠️  Bu işlem şunları silecektir:")
    print("   - İndirilen veritabanı dosyaları")
    print("   - Checkpoint dosyaları (local)")
    print("   URL cache'i uygulama başladığında pCloud'dan yeniden yüklenecektir.\n")
    
    response = input("Devam etmek istiyor musunuz? (e/h): ")
    if response.lower() in ['e', 'evet', 'y', 'yes']:
        clear_yargitay_cache()
    else:
        print("İşlem iptal edildi.")

