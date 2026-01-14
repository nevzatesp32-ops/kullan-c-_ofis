"""
Yargıtay Scraper - pCloud İşlemleri Modülü
pCloud login, upload, download, folder yönetimi
"""
import requests
import hashlib
import time
import threading
from pathlib import Path
from typing import Optional, List, Dict
from yargitay_config import get_env_var, PCLOUD_BASE_PATH, PCLOUD_CHECKPOINT_PATH


class PCloudClient:
    def __init__(self, temp_dir: str, print_lock: threading.Lock):
        self.temp_dir = temp_dir
        self.print_lock = print_lock
        
        # pCloud ayarları
        self.pcloud_enabled = get_env_var('PCLOUD_ENABLED', 'true').lower() == 'true'
        self.pcloud_email = get_env_var('PCLOUD_EMAIL', '')
        self.pcloud_password = get_env_var('PCLOUD_PASSWORD', '')
        self.pcloud_data_center = get_env_var('PCLOUD_DATA_CENTER', 'eu')
        self.pcloud_base_path = PCLOUD_BASE_PATH
        self.pcloud_checkpoint_path = PCLOUD_CHECKPOINT_PATH
        self.pcloud_auth_token = None
        self.pcloud_api_url = 'https://eapi.pcloud.com' if self.pcloud_data_center == 'eu' else 'https://api.pcloud.com'
        self.pcloud_lock = threading.Lock()
        
        # Cache
        self.db_file_cache = {}  # {pcloud_path: (temp_path, last_modified_time)}
        self.db_cache_ttl = 300  # 5 dakika
        
        # Bozuk dosya listesi
        self.corrupted_db_files = []
        
    def login(self) -> bool:
        """pCloud'a email/password ile giriş yap"""
        if not self.pcloud_enabled:
            return False
        
        if not self.pcloud_email or not self.pcloud_password:
            with self.print_lock:
                print("  ⚠ pCloud email/password bulunamadı.")
            return False
        
        try:
            # Digest al
            digest_response = requests.get(f"{self.pcloud_api_url}/getdigest", timeout=30)
            if digest_response.status_code != 200:
                return False
            
            digest_data = digest_response.json()
            if digest_data.get('result') != 0:
                return False
            
            digest = digest_data.get('digest')
            if not digest:
                return False
            
            # Password hash oluştur
            email_lower = self.pcloud_email.lower()
            email_hash = hashlib.sha1(email_lower.encode('utf-8')).hexdigest()
            password_digest = hashlib.sha1(
                (self.pcloud_password + email_hash + digest).encode('utf-8')
            ).hexdigest()
            
            # Login
            response = requests.get(
                f"{self.pcloud_api_url}/userinfo",
                params={
                    'getauth': '1',
                    'logout': '1',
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
            if not self.pcloud_auth_token:
                return False
            
            with self.print_lock:
                print("  ✅ pCloud login başarılı")
            return True
            
        except Exception as e:
            with self.print_lock:
                print(f"  ✗ pCloud login hatası: {e}")
            return False
    
    def ensure_folder(self, folder_path: str) -> Optional[int]:
        """pCloud'ta klasör oluştur ve folder ID döndür"""
        if not self.pcloud_auth_token:
            if not self.login():
                return None
        
        try:
            parts = [p for p in folder_path.split('/') if p]
            folder_id = 0
            
            for part in parts:
                response = requests.get(
                    f"{self.pcloud_api_url}/listfolder",
                    params={'auth': self.pcloud_auth_token, 'folderid': folder_id},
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
                            params={'auth': self.pcloud_auth_token, 'folderid': folder_id, 'name': part},
                            timeout=30
                        )
                        
                        if response.status_code == 200:
                            data = response.json()
                            if data.get('result') == 0:
                                folder_id = data.get('metadata', {}).get('folderid', 0)
                            else:
                                return None
                        else:
                            return None
            
            return folder_id
            
        except Exception as e:
            with self.print_lock:
                print(f"  ✗ pCloud klasör oluşturma hatası: {e}")
            return None
    
    def upload_file(self, file_path: Path, pcloud_path: str) -> bool:
        """pCloud'a dosya yükle"""
        if not self.pcloud_enabled:
            return False
        
        if not self.pcloud_auth_token:
            if not self.login():
                return False
        
        try:
            path_parts = pcloud_path.split('/')
            file_name = path_parts[-1]
            folder_path = '/'.join(path_parts[:-1])
            
            folder_id = self.ensure_folder(folder_path)
            if folder_id is None:
                return False
            
            with open(file_path, 'rb') as f:
                file_data = f.read()
            
            files = {'file': (file_name, file_data, 'application/octet-stream')}
            
            response = requests.post(
                f"{self.pcloud_api_url}/uploadfile",
                params={'auth': self.pcloud_auth_token, 'folderid': str(folder_id), 'filename': file_name},
                files=files,
                timeout=300
            )
            
            if response.status_code != 200:
                with self.print_lock:
                    print(f"  ✗ pCloud upload hatası: HTTP {response.status_code}")
                return False
            
            data = response.json()
            if data.get('result') != 0:
                return False
            
            return True
            
        except Exception as e:
            with self.print_lock:
                print(f"  ✗ pCloud upload hatası: {e}")
            return False
    
    def download_file(self, pcloud_path: str, get_temp_db_path_func) -> Optional[Path]:
        """pCloud'dan dosya indir"""
        if not self.pcloud_enabled:
            return None
        
        if pcloud_path in self.corrupted_db_files:
            temp_path = get_temp_db_path_func(pcloud_path)
            temp_path.parent.mkdir(parents=True, exist_ok=True)
            return temp_path
        
        if not self.pcloud_auth_token:
            if not self.login():
                return None
        
        try:
            temp_path = get_temp_db_path_func(pcloud_path)
            
            # Cache kontrolü
            current_time = time.time()
            if pcloud_path in self.db_file_cache:
                cached_path, cached_time = self.db_file_cache[pcloud_path]
                if cached_path.exists() and (current_time - cached_time) < self.db_cache_ttl:
                    return cached_path
            
            path_parts = pcloud_path.split('/')
            file_name = path_parts[-1]
            folder_path = '/'.join(path_parts[:-1])
            
            folder_id = self.ensure_folder(folder_path)
            if folder_id is None:
                return temp_path
            
            response = requests.get(
                f"{self.pcloud_api_url}/listfolder",
                params={'auth': self.pcloud_auth_token, 'folderid': folder_id},
                timeout=30
            )
            
            if response.status_code != 200:
                return temp_path
            
            data = response.json()
            if data.get('result') != 0:
                return temp_path
            
            contents = data.get('metadata', {}).get('contents', [])
            file_found = None
            for item in contents:
                if item.get('name') == file_name and item.get('isfolder', 0) == 0:
                    file_found = item
                    break
            
            if not file_found:
                return temp_path
            
            file_id = file_found.get('fileid')
            download_response = requests.get(
                f"{self.pcloud_api_url}/getfilelink",
                params={'auth': self.pcloud_auth_token, 'fileid': file_id},
                timeout=30
            )
            
            if download_response.status_code != 200:
                return temp_path
            
            download_data = download_response.json()
            if download_data.get('result') != 0:
                return temp_path
            
            hosts = download_data.get('hosts', [])
            path = download_data.get('path', '')
            if not hosts or not path:
                return temp_path
            
            download_url = f"https://{hosts[0]}{path}"
            file_response = requests.get(download_url, timeout=300)
            if file_response.status_code == 200:
                temp_path.parent.mkdir(parents=True, exist_ok=True)
                with open(temp_path, 'wb') as f:
                    f.write(file_response.content)
                self.db_file_cache[pcloud_path] = (temp_path, current_time)
                return temp_path
            
            return temp_path
            
        except Exception as e:
            with self.print_lock:
                print(f"  ⚠ pCloud indirme hatası: {e}")
            return get_temp_db_path_func(pcloud_path)
    
    def download_checkpoint(self, checkpoint_name: str) -> Optional[Path]:
        """pCloud'dan checkpoint dosyasını indir"""
        pcloud_path = f"{self.pcloud_checkpoint_path}/{checkpoint_name}"
        temp_path = Path(self.temp_dir) / "yargitay_checkpoints" / checkpoint_name
        temp_path.parent.mkdir(parents=True, exist_ok=True)
        
        # get_temp_db_path yerine doğrudan temp_path kullan
        downloaded = self.download_file(pcloud_path, lambda p: temp_path)
        if downloaded and downloaded.exists():
            return downloaded
        return None
    
    def list_databases(self) -> List[str]:
        """pCloud'dan tüm decisions.db dosyalarının path'lerini al"""
        if not self.pcloud_enabled:
            return []
        
        if not self.pcloud_auth_token:
            if not self.login():
                return []
        
        try:
            db_paths = []
            folder_id = self.ensure_folder(self.pcloud_base_path)
            if folder_id is None:
                return []
            
            def scan_folder(folder_id: int, current_path: str):
                try:
                    response = requests.get(
                        f"{self.pcloud_api_url}/listfolder",
                        params={'auth': self.pcloud_auth_token, 'folderid': folder_id},
                        timeout=30
                    )
                    
                    if response.status_code != 200:
                        return
                    
                    data = response.json()
                    if data.get('result') != 0:
                        return
                    
                    contents = data.get('metadata', {}).get('contents', [])
                    for item in contents:
                        if item.get('isfolder', 0) == 1:
                            scan_folder(item.get('folderid'), f"{current_path}/{item.get('name')}")
                        elif item.get('name') == 'decisions.db':
                            db_paths.append(f"{current_path}/decisions.db")
                
                except Exception as e:
                    pass
            
            scan_folder(folder_id, self.pcloud_base_path)
            return db_paths
            
        except Exception as e:
            with self.print_lock:
                print(f"  ⚠ pCloud veritabanı listesi alınamadı: {e}")
            return []

