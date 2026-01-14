"""pCloud'daki veritabanı dosyalarındaki toplam karar sayısını kontrol et"""
import sqlite3
import requests
import hashlib
import tempfile
from pathlib import Path
from typing import List, Optional

# .env.local dosyasını oku (Evg uygulaması klasöründen)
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
            print(f"  ⚠ .env.local dosyası okunamadı: {e}")
    return env_vars

import os
EVG_APP_PATH = r"C:\Users\HP\Desktop\Evg uygulaması"
ENV_FILE_PATH = os.path.join(EVG_APP_PATH, ".env.local")
env_vars = load_env_from_file(ENV_FILE_PATH)

def get_env_var(key: str, default: str = '') -> str:
    """Environment variable'ı al (önce sistem, sonra .env.local)"""
    return os.getenv(key, env_vars.get(key, default))

class PCloudCounter:
    def __init__(self):
        self.pcloud_enabled = get_env_var('PCLOUD_ENABLED', 'true').lower() == 'true'
        self.pcloud_email = get_env_var('PCLOUD_EMAIL', '')
        self.pcloud_password = get_env_var('PCLOUD_PASSWORD', '')
        self.pcloud_data_center = get_env_var('PCLOUD_DATA_CENTER', 'eu')
        self.pcloud_base_path = 'EVG_data/istinaf/Bölge Adliye Mahkemesi'
        self.pcloud_auth_token = None
        self.pcloud_api_url = 'https://eapi.pcloud.com' if self.pcloud_data_center == 'eu' else 'https://api.pcloud.com'
        self.temp_dir = tempfile.gettempdir()
        
    def pcloud_login(self) -> bool:
        """pCloud'a login yap ve auth token al"""
        if not self.pcloud_enabled or not self.pcloud_email or not self.pcloud_password:
            return False
        
        try:
            # Digest al
            digest_response = requests.get(
                f"{self.pcloud_api_url}/getdigest",
                timeout=30
            )
            if digest_response.status_code != 200:
                return False
            
            digest_data = digest_response.json()
            if digest_data.get('result') != 0:
                return False
            
            digest = digest_data.get('digest', '')
            if not digest:
                return False
            
            # Password digest hesapla
            password_digest = hashlib.sha1(
                (self.pcloud_password + hashlib.sha1(self.pcloud_email.lower().encode()).hexdigest() + digest).encode()
            ).hexdigest()
            
            # Login yap
            response = requests.get(
                f"{self.pcloud_api_url}/userinfo",
                params={
                    'getauth': '1',
                    'username': self.pcloud_email,
                    'digest': digest,
                    'passworddigest': password_digest,
                    'authexpire': '31536000'
                },
                timeout=30
            )
            
            if response.status_code != 200:
                return False
            
            data = response.json()
            if data.get('result') != 0:
                return False
            
            self.pcloud_auth_token = data.get('auth')
            return self.pcloud_auth_token is not None
            
        except Exception as e:
            print(f"  ✗ pCloud login hatası: {e}")
            return False
    
    def pcloud_ensure_folder(self, folder_path: str) -> Optional[int]:
        """pCloud'ta klasör oluştur (yoksa) ve folder ID döndür"""
        if not self.pcloud_auth_token:
            if not self.pcloud_login():
                return None
        
        try:
            parts = [p for p in folder_path.split('/') if p]
            folder_id = 0
            
            for part in parts:
                response = requests.get(
                    f"{self.pcloud_api_url}/listfolder",
                    params={
                        'auth': self.pcloud_auth_token,
                        'folderid': folder_id
                    },
                    timeout=30
                )
                
                if response.status_code != 200:
                    continue
                
                data = response.json()
                if data.get('result') == 0:
                    contents = data.get('metadata', {}).get('contents', [])
                    found = False
                    for item in contents:
                        if item.get('name') == part and item.get('isfolder', 0) == 1:
                            folder_id = item.get('folderid', 0)
                            found = True
                            break
                    
                    if not found:
                        response = requests.get(
                            f"{self.pcloud_api_url}/createfolder",
                            params={
                                'auth': self.pcloud_auth_token,
                                'folderid': folder_id,
                                'name': part
                            },
                            timeout=30
                        )
                        if response.status_code == 200:
                            data = response.json()
                            if data.get('result') == 0:
                                folder_id = data.get('metadata', {}).get('folderid', 0)
            
            return folder_id
            
        except Exception as e:
            return None
    
    def pcloud_list_databases(self) -> List[str]:
        """pCloud'dan tüm decisions.db dosyalarının path'lerini al"""
        if not self.pcloud_enabled:
            return []
        
        if not self.pcloud_auth_token:
            if not self.pcloud_login():
                return []
        
        try:
            db_paths = []
            folder_id = self.pcloud_ensure_folder(self.pcloud_base_path)
            if folder_id is None:
                return []
            
            scanned_folders = 0
            def scan_folder(folder_id: int, current_path: str, depth: int = 0):
                nonlocal scanned_folders
                try:
                    # Progress göster (her 10 klasörde bir)
                    scanned_folders += 1
                    if scanned_folders % 10 == 0:
                        print(f"  📁 {scanned_folders} klasör taranıyor... ({len(db_paths)} veritabanı bulundu)", end='\r')
                    
                    response = requests.get(
                        f"{self.pcloud_api_url}/listfolder",
                        params={
                            'auth': self.pcloud_auth_token,
                            'folderid': folder_id
                        },
                        timeout=60  # Timeout'u artır
                    )
                    
                    if response.status_code != 200:
                        return
                    
                    data = response.json()
                    if data.get('result') != 0:
                        return
                    
                    contents = data.get('metadata', {}).get('contents', [])
                    for item in contents:
                        if item.get('isfolder', 0) == 1:
                            # Maksimum derinlik kontrolü (sonsuz döngüyü önlemek için)
                            if depth < 10:
                                scan_folder(item.get('folderid'), f"{current_path}/{item.get('name')}", depth + 1)
                        elif item.get('name') == 'decisions.db':
                            db_paths.append(f"{current_path}/decisions.db")
                
                except requests.exceptions.Timeout:
                    print(f"\n  ⚠ Timeout: {current_path}")
                    return
                except requests.exceptions.RequestException as e:
                    print(f"\n  ⚠ Ağ hatası ({current_path}): {e}")
                    return
                except Exception as e:
                    print(f"\n  ⚠ Hata ({current_path}): {e}")
                    return
            
            print("  📁 Klasörler taranıyor...")
            scan_folder(folder_id, self.pcloud_base_path, 0)
            print(f"\n  ✅ Tarama tamamlandı: {scanned_folders} klasör, {len(db_paths)} veritabanı bulundu")
            return db_paths
            
        except Exception as e:
            return []
    
    def pcloud_download_file(self, pcloud_path: str) -> Optional[Path]:
        """pCloud'dan dosya indir ve geçici dizine kaydet"""
        if not self.pcloud_enabled:
            return None
        
        if not self.pcloud_auth_token:
            if not self.pcloud_login():
                return None
        
        try:
            # Geçici dosya path'i oluştur
            temp_base = Path(self.temp_dir) / "istinaf_pcloud"
            path_parts = pcloud_path.split('/')
            temp_path = temp_base
            for part in path_parts:
                temp_path = temp_path / part
            temp_path.parent.mkdir(parents=True, exist_ok=True)
            
            # pCloud'dan dosya indir
            path_parts = pcloud_path.split('/')
            file_name = path_parts[-1]
            folder_path = '/'.join(path_parts[:-1])
            
            folder_id = self.pcloud_ensure_folder(folder_path)
            if folder_id is None:
                return None
            
            # Dosyayı bul
            response = requests.get(
                f"{self.pcloud_api_url}/listfolder",
                params={
                    'auth': self.pcloud_auth_token,
                    'folderid': folder_id
                },
                timeout=30
            )
            
            if response.status_code != 200:
                return None
            
            data = response.json()
            if data.get('result') != 0:
                return None
            
            contents = data.get('metadata', {}).get('contents', [])
            file_found = None
            for item in contents:
                if item.get('name') == file_name and item.get('isfolder', 0) == 0:
                    file_found = item
                    break
            
            if not file_found:
                return None
            
            # Dosyayı indir
            file_id = file_found.get('fileid')
            download_response = requests.get(
                f"{self.pcloud_api_url}/getfilelink",
                params={
                    'auth': self.pcloud_auth_token,
                    'fileid': file_id
                },
                timeout=30
            )
            
            if download_response.status_code != 200:
                return None
            
            download_data = download_response.json()
            if download_data.get('result') != 0:
                return None
            
            hosts = download_data.get('hosts', [])
            path = download_data.get('path', '')
            if not hosts or not path:
                return None
            
            download_url = f"https://{hosts[0]}{path}"
            file_response = requests.get(download_url, timeout=300)
            if file_response.status_code == 200:
                temp_path.parent.mkdir(parents=True, exist_ok=True)
                with open(temp_path, 'wb') as f:
                    f.write(file_response.content)
                return temp_path
            
            return None
            
        except Exception as e:
            return None

def count_all_decisions():
    """pCloud'daki tüm veritabanı dosyalarındaki karar sayısını topla"""
    print("📊 pCloud'daki karar sayısı kontrol ediliyor...\n")
    
    counter = PCloudCounter()
    
    if not counter.pcloud_enabled:
        print("❌ pCloud entegrasyonu devre dışı")
        return
    
    if not counter.pcloud_login():
        print("❌ pCloud'a giriş yapılamadı")
        return
    
    print("✅ pCloud'a giriş yapıldı\n")
    
    # Tüm veritabanı dosyalarını listele
    print("📁 Veritabanı dosyaları listeleniyor...")
    db_paths = counter.pcloud_list_databases()
    
    if not db_paths:
        print("❌ Veritabanı dosyası bulunamadı")
        return
    
    print(f"📊 {len(db_paths)} veritabanı dosyası bulundu\n")
    print("Kontrol ediliyor...\n")
    
    total_count = 0
    file_counts = []
    error_files = []
    
    for i, pcloud_path in enumerate(db_paths, 1):
        try:
            # Path'i parse et: EVG_data/istinaf/Bölge Adliye Mahkemesi/{Şehir} Bölge Adliye Mahkemesi/{Daire}. Hukuk Dairesi/decisions.db
            path_parts = pcloud_path.split('/')
            # Şehir ve daire bilgisini al
            if len(path_parts) >= 4:
                sehir = path_parts[-3]  # Şehir Bölge Adliye Mahkemesi
                daire = path_parts[-2]  # X. Hukuk Dairesi
                display_name = f"{sehir} - {daire}"
            else:
                display_name = '/'.join(path_parts[-2:])
            print(f"  [{i}/{len(db_paths)}] {display_name}", end=" ... ")
            
            # Dosyayı indir
            temp_path = counter.pcloud_download_file(pcloud_path)
            if temp_path is None or not temp_path.exists():
                print("❌ İndirilemedi")
                error_files.append((pcloud_path, "İndirilemedi"))
                continue
            
            # Veritabanını aç ve say
            conn = sqlite3.connect(str(temp_path), timeout=5.0)
            cursor = conn.cursor()
            cursor.execute("SELECT COUNT(*) FROM decisions")
            count = cursor.fetchone()[0]
            conn.close()
            
            total_count += count
            if count > 0:
                file_counts.append((pcloud_path, count))
                print(f"✅ {count:,} karar")
            else:
                print("ℹ️  0 karar")
                
        except Exception as e:
            print(f"❌ Hata: {e}")
            error_files.append((pcloud_path, str(e)))
    
    # Sonuçları göster
    print("\n" + "=" * 70)
    print(f"📊 TOPLAM KAYITLI KARAR SAYISI: {total_count:,}")
    print("=" * 70)
    
    if file_counts:
        print(f"\n📁 Kayıt içeren dosyalar ({len(file_counts)} dosya):")
        print("-" * 70)
        file_counts.sort(key=lambda x: x[1], reverse=True)
        for pcloud_path, count in file_counts[:20]:
            path_parts = pcloud_path.split('/')
            # Şehir ve daire bilgisini al
            if len(path_parts) >= 4:
                sehir = path_parts[-3]  # Şehir Bölge Adliye Mahkemesi
                daire = path_parts[-2]  # X. Hukuk Dairesi
                display_path = f"{sehir} - {daire}"
            else:
                display_path = '/'.join(path_parts[-2:])
            print(f"  {count:>6,} kayıt - {display_path}")
        
        if len(file_counts) > 20:
            print(f"  ... ve {len(file_counts) - 20} dosya daha")
    
    if error_files:
        print(f"\n⚠️  Hata veren dosyalar ({len(error_files)} dosya):")
        print("-" * 70)
        for pcloud_path, error in error_files[:10]:
            path_parts = pcloud_path.split('/')
            # Şehir ve daire bilgisini al
            if len(path_parts) >= 4:
                sehir = path_parts[-3]  # Şehir Bölge Adliye Mahkemesi
                daire = path_parts[-2]  # X. Hukuk Dairesi
                display_path = f"{sehir} - {daire}"
            else:
                display_path = '/'.join(path_parts[-2:])
            print(f"  {display_path}: {error}")
    
    print("\n" + "=" * 70)

if __name__ == "__main__":
    count_all_decisions()
