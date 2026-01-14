"""
EMSAL UYAP İstinaf Karar Arama ve Görüntüleme Scripti - SQLite + FTS5 Versiyonu
- Kararları SQLite veritabanına kaydeder (FTS5 ile hızlı arama)
- Mahkeme türü + mahkeme bazlı sharding (her mahkeme için ayrı DB)
- Standalone script ile uyumlu klasör yapısı mantığı
- HTML görüntüleme web sitesinde dinamik olarak yapılacak (disk alanından tasarruf)
"""
import requests
import json
from bs4 import BeautifulSoup
import os
import sqlite3
import re
import time
import subprocess
from typing import List, Dict, Optional, Tuple
from pathlib import Path
import threading
import queue
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
import hashlib
import tempfile

# .env.local dosyasını oku (Evg uygulaması klasöründen)
def load_env_from_file(env_file_path: str):
    """Evg uygulaması klasöründeki .env.local dosyasını oku"""
    env_vars = {}
    if os.path.exists(env_file_path):
        try:
            with open(env_file_path, 'r', encoding='utf-8') as f:
                for line in f:
                    line = line.strip()
                    # Yorum satırlarını ve boş satırları atla
                    if not line or line.startswith('#'):
                        continue
                    # KEY=VALUE formatını parse et
                    if '=' in line:
                        key, value = line.split('=', 1)
                        key = key.strip()
                        value = value.strip().strip('"').strip("'")
                        env_vars[key] = value
        except Exception as e:
            print(f"   ⚠ .env.local dosyası okunamadı: {e}")
    return env_vars

# Evg uygulaması klasöründeki .env.local dosyasını oku
EVG_APP_PATH = r"C:\Users\HP\Desktop\Evg uygulaması"
ENV_FILE_PATH = os.path.join(EVG_APP_PATH, ".env.local")
env_vars = load_env_from_file(ENV_FILE_PATH)

# Environment variable'ları yükle (önce sistem env, sonra .env.local)
def get_env_var(key: str, default: str = '') -> str:
    """Environment variable'ı al (önce sistem, sonra .env.local)"""
    return os.getenv(key, env_vars.get(key, default))

# Brotli desteği için
try:
    import brotli
    BROTLI_AVAILABLE = True
except ImportError:
    BROTLI_AVAILABLE = False

# FTS5 desteğini kontrol et
FTS5_AVAILABLE = False
try:
    test_conn = sqlite3.connect(":memory:")
    test_conn.execute("CREATE VIRTUAL TABLE test_fts USING fts5(content)")
    test_conn.execute("INSERT INTO test_fts VALUES ('test')")
    result = test_conn.execute("SELECT * FROM test_fts WHERE test_fts MATCH 'test'").fetchone()
    test_conn.close()
    FTS5_AVAILABLE = True
except Exception as e:
    FTS5_AVAILABLE = False
    print(f"⚠ FTS5 desteği kontrol edilemedi: {e}")

class IstinafScraperSQLite:
    def __init__(self):
        import sys
        sys.stdout.flush()
        
        self.base_url = "https://emsal.uyap.gov.tr"
        self.print_lock = threading.Lock()
        
        print("   [DEBUG] Session oluşturuluyor...")
        sys.stdout.flush()
        self.session = requests.Session()
        
        # Connection pooling için keep-alive ayarları
        print("   [DEBUG] HTTP adapter ayarlanıyor...")
        sys.stdout.flush()
        adapter = requests.adapters.HTTPAdapter(
            pool_connections=20,  # Connection pool boyutu
            pool_maxsize=20,       # Max connection sayısı
            max_retries=3,         # Retry sayısı
            pool_block=False       # Non-blocking pool
        )
        self.session.mount('http://', adapter)
        self.session.mount('https://', adapter)
        
        # P klasörü kaldırıldı - artık sadece pCloud kullanılıyor
        self.temp_dir = tempfile.gettempdir()  # Geçici dosyalar için temp dizin
        self.pcloud_checkpoint_path = 'EVG_data/istinaf/checkpoints'  # Checkpoint dosyaları için pCloud path
        
        # pCloud ayarları (.env.local dosyasından oku)
        self.pcloud_enabled = get_env_var('PCLOUD_ENABLED', 'true').lower() == 'true'
        self.pcloud_email = get_env_var('PCLOUD_EMAIL', '')
        self.pcloud_password = get_env_var('PCLOUD_PASSWORD', '')
        self.pcloud_data_center = get_env_var('PCLOUD_DATA_CENTER', 'eu')  # 'eu' veya 'us'
        self.pcloud_base_path = 'EVG_data/istinaf/Bölge Adliye Mahkemesi'  # pCloud'ta kaydedilecek yol
        self.pcloud_auth_token = None  # pCloud auth token (login sonrası)
        self.pcloud_api_url = 'https://eapi.pcloud.com' if self.pcloud_data_center == 'eu' else 'https://api.pcloud.com'
        self.pcloud_lock = threading.Lock()  # pCloud işlemleri için thread-safe
        
        # pCloud durumu bilgilendirmesi
        if self.pcloud_enabled:
            if self.pcloud_email and self.pcloud_password:
                print(f"   ✅ pCloud entegrasyonu aktif (Data Center: {self.pcloud_data_center})")
                sys.stdout.flush()
            else:
                print(f"   ⚠ pCloud entegrasyonu aktif ama email/password bulunamadı")
                print(f"      PCLOUD_EMAIL ve PCLOUD_PASSWORD environment variable'larını ayarlayın")
                sys.stdout.flush()
        else:
            print(f"   ℹ pCloud entegrasyonu devre dışı (PCLOUD_ENABLED=false)")
            sys.stdout.flush()
        
        # DB bağlantıları cache (thread-safe) - geçici dosyalar için
        self.db_connections = {}
        self.db_locks = {}  # Her DB için ayrı lock
        
        # Captcha sayacı
        self.captcha_count = 0  # Toplam captcha hatası sayısı
        self.last_captcha_time = 0  # Son captcha hatası zamanı
        self.skipped_decisions = []  # Captcha sebebiyle atlanan kararların listesi (manuel indirme için)
        self.skipped_pages = []  # Boş sayfaların listesi (daha sonra tekrar denenmek için)
        self.failed_save_decisions = []  # Veritabanı kayıt hatası olan kararların listesi (tekrar denenmek için)
        self.pending_saves = []  # Kaydedilmeyi bekleyen kararlar (captcha bekleme süresinde kaydedilecek)
        self.corrupted_db_files = []  # Bozuk veritabanı dosyalarının listesi (düzeltme için)
        self.last_db_check_time = 0  # Son veritabanı kontrol zamanı (her captcha'da kontrol etmemek için)
        
        # Performans optimizasyonu: Batch yükleme
        self.dirty_databases = set()  # Yüklenmeyi bekleyen veritabanları (pcloud_path)
        self.upload_batch_size = 10  # Her 10 kayıt sonrası yükle
        self.upload_interval = 30  # 30 saniyede bir yükle
        self.db_cache_ttl = 300  # Veritabanı cache TTL (5 dakika)
        self.last_upload_time = 0  # Son yükleme zamanı
        self.upload_thread_running = False  # Yükleme thread durumu
        self.db_file_cache = {}  # Dosya cache: {pcloud_path: (temp_path, last_modified_time)}
        
        print("   [DEBUG] Session headers ayarlanıyor...")
        sys.stdout.flush()
        # Session headers - emsal.uyap.gov.tr için
        # Not: Brotli (br) encoding'i kaldırıldı - requests otomatik decode edemiyor
        self.session.headers.update({
            'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/142.0.0.0 Safari/537.36',
            'Accept': 'text/html,application/json, */*',
            'Accept-Language': 'tr-TR,tr;q=0.9,en-US;q=0.8,en;q=0.7',
            'Accept-Encoding': 'gzip, deflate',  # Brotli (br) kaldırıldı
            'Content-Type': 'application/json; charset=UTF-8',
            'Origin': 'https://emsal.uyap.gov.tr',
            'Referer': 'https://emsal.uyap.gov.tr/',
            'X-Requested-With': 'XMLHttpRequest',
            'sec-ch-ua': '"Chromium";v="142", "Google Chrome";v="142", "Not_A Brand";v="99"',
            'sec-ch-ua-mobile': '?0',
            'sec-ch-ua-platform': '"Windows"',
            'sec-fetch-dest': 'empty',
            'sec-fetch-mode': 'cors',
            'sec-fetch-site': 'same-origin'
        })
        
        print("   [DEBUG] Klasörler oluşturuluyor...")
        sys.stdout.flush()
        print(f"   [DEBUG] pCloud entegrasyonu: {'Aktif' if self.pcloud_enabled else 'Devre dışı'}")
        sys.stdout.flush()
        
        # DB ve HTML klasörlerini oluştur - Timeout ile
        def create_dir_with_timeout(path, timeout=5):
            """Klasör oluşturmayı timeout ile yap"""
            result = [None]
            exception = [None]
            
            def create():
                try:
                    if os.path.exists(path) and os.path.isdir(path):
                        print(f"   [DEBUG] Klasör zaten var: {path}")
                        sys.stdout.flush()
                        result[0] = True
                        return
                    os.makedirs(path, exist_ok=True)
                    result[0] = True
                except Exception as e:
                    exception[0] = e
                    result[0] = False
            
            thread = threading.Thread(target=create)
            thread.daemon = True
            thread.start()
            thread.join(timeout)
            
            if thread.is_alive():
                print(f"   ⚠ Klasör oluşturma timeout: {path} ({timeout} saniye)")
                print(f"   ⚠ Network drive erişim sorunu olabilir. Script devam ediyor...")
                sys.stdout.flush()
                return False
            
            if exception[0]:
                print(f"   ⚠ Klasör oluşturma hatası: {exception[0]}")
                sys.stdout.flush()
                return False
            
            return result[0]
        
        # P klasörü kaldırıldı - artık sadece pCloud kullanılıyor
        # Geçici dizin otomatik oluşturulur, kontrol gerekmez
        
        # İlk istekte JSESSIONID cookie'si otomatik alınır
        # Ana sayfaya bir istek göndererek cookie alalım
        try:
            print("   🔄 İlk istek gönderiliyor (cookie almak için)...")
            sys.stdout.flush()
            initial_response = self.session.get(f"{self.base_url}/", timeout=10)
            if initial_response.status_code == 200:
                print("   ✓ İlk istek başarılı, cookie alındı")
                sys.stdout.flush()
            else:
                print(f"   ⚠ İlk istek uyarısı: {initial_response.status_code}")
                sys.stdout.flush()
        except Exception as e:
            print(f"   ⚠ İlk istek hatası (devam ediliyor): {e}")
            sys.stdout.flush()
        
        print("   ✓ Session hazır (JSESSIONID otomatik yönetilecek)")
        sys.stdout.flush()
        
        # Arka plan yükleme thread'ini başlat
        if self.pcloud_enabled:
            self.upload_thread_running = True
            upload_thread = threading.Thread(target=self.background_uploader, daemon=True)
            upload_thread.start()
            print("   ✓ Arka plan yükleme thread'i başlatıldı")
            sys.stdout.flush()
    
    def wait_with_save(self, wait_time=10, checkpoint_file=None, checkpoint_data=None, total_saved=None):
        """Captcha bekleme süresinde bekleyen kararları periyodik olarak kaydet ve önceki hatalı kararları dene"""
        import time
        import json
        import os
        start_time = time.time()
        saved_count = 0
        total_in_queue = len(self.pending_saves)
        period_interval = 2  # Her 2 saniyede bir periyot (daha fazla karar kaydedilebilir)
        
        # Toplam bekleme süresini periyotlara böl
        num_periods = max(1, int(wait_time / period_interval))
        if num_periods == 1:
            # Tek periyot varsa tüm süreyi kullan
            items_per_period = len(self.pending_saves) if self.pending_saves else 0
        else:
            # Birden fazla periyot varsa eşit dağıt
            items_per_period = max(1, len(self.pending_saves) // num_periods) if self.pending_saves else 0
        
        period_start = time.time()
        
        # Her periyotta bir batch kaydet ve önceki hatalı kararları dene
        for period in range(num_periods):
            period_elapsed = time.time() - period_start
            if period_elapsed >= period_interval and period > 0:
                # Önceki periyot tamamlandı, yeni periyoda geç
                period_start = time.time()
            
            # Bu periyotta kaydedilecek karar sayısı (pending_saves)
            batch_size = min(items_per_period, len(self.pending_saves))
            period_saved = 0
            
            # Pending saves batch kaydet
            for _ in range(batch_size):
                if not self.pending_saves:
                    break
                
                decision_data = None
                url = None
                try:
                    decision_data, url = self.pending_saves.pop(0)
                    if self.save_to_sqlite(decision_data, url):
                        saved_count += 1
                        period_saved += 1
                        if total_saved is not None:
                            total_saved[0] += 1
                except Exception as e:
                    if decision_data is not None and url is not None:
                        self.pending_saves.insert(0, (decision_data, url))
                    with self.print_lock:
                        print(f"  ⚠ Kayıt hatası (queue'ya geri eklendi): {e}")
                    break
            
            # Failed save decisions'ı dene (decision_data varsa direkt kaydet)
            # Her periyotta süre bitene kadar veya başarısız olana kadar devam et
            failed_retry_count = 0
            period_failed_start = time.time()
            max_failed_time = period_interval * 0.8  # Periyot süresinin %80'ini failed kararlara ayır
            
            if len(self.failed_save_decisions) > 0:
                for failed in self.failed_save_decisions[:]:  # Kopya al
                    # Süre kontrolü
                    if time.time() - period_failed_start > max_failed_time:
                        break
                    
                    # Karar verisi varsa direkt kaydet (UYAP'a bağlanmadan)
                    decision_data = failed.get('decision_data')
                    if decision_data:
                        # Zaten varsa listeden çıkar (decision_data ile kontrol et)
                        if self.check_url_in_db(failed['url'], decision_data):
                            self.failed_save_decisions.remove(failed)
                            continue
                        
                        with self.print_lock:
                            print(f"  🔄 Tekrar deneniyor: {failed.get('title', failed['url'])[:50]}...")
                        try:
                            if self.save_to_sqlite(decision_data, failed['url']):
                                self.failed_save_decisions.remove(failed)
                                saved_count += 1
                                failed_retry_count += 1
                                if total_saved is not None:
                                    total_saved[0] += 1
                                with self.print_lock:
                                    print(f"  ✓ Başarıyla kaydedildi (Kalan: {len(self.failed_save_decisions)})")
                        except Exception as e:
                            with self.print_lock:
                                print(f"  ✗ Hala kaydedilemedi: {e}")
                            # Hata durumunda bir sonrakine geç (listedeki sıradaki kararı dene)
                            continue
                    else:
                        # decision_data yoksa atla (UYAP'a bağlanmak gerekir)
                        continue
            
            # Skipped decisions'ı dene (sadece decision_data olanları, UYAP'a bağlanmadan)
            skipped_retry_count = 0
            if len(self.skipped_decisions) > 0:
                for skipped in self.skipped_decisions[:]:  # Kopya al
                    # decision_data varsa kontrol et
                    decision_data = skipped.get('decision_data')
                    if decision_data:
                        # Zaten varsa listeden çıkar
                        if self.check_url_in_db(skipped['url'], decision_data):
                            self.skipped_decisions.remove(skipped)
                            continue
                    
                    # Skipped decisions genelde decision_data içermez, bu yüzden atla
                    # (UYAP'a bağlanmak gerekiyor, bu bekleme sırasında yapılmaz)
                    
                    # Her periyotta sadece bir tane kontrol et
                    if skipped_retry_count >= 1:
                        break
            
            # Batch yükleme kontrolü kaldırıldı - sadece background_uploader thread'i yükleme yapacak
            # (Her periyotta kontrol etmek çok sık yükleme yapılmasına neden oluyordu)
            
            if period_saved > 0 or failed_retry_count > 0:
                with self.print_lock:
                    status_parts = []
                    if period_saved > 0:
                        status_parts.append(f"{period_saved} queue")
                    if failed_retry_count > 0:
                        status_parts.append(f"{failed_retry_count} failed")
                    dirty_count = len(self.dirty_databases)
                    if dirty_count > 0:
                        status_parts.append(f"{dirty_count} yükleme bekliyor")
                    print(f"  💾 Periyot {period+1}/{num_periods}: {', '.join(status_parts)} kaydedildi (Kalan: {len(self.pending_saves)} queue, {len(self.failed_save_decisions)} failed)")
            
            # Checkpoint kaydet (her periyotta) - pCloud'a
            if checkpoint_file and checkpoint_data:
                try:
                    if total_saved is not None:
                        checkpoint_data['total_saved'] = total_saved[0]
                    checkpoint_data['skipped_decisions'] = self.skipped_decisions
                    checkpoint_data['failed_save_decisions'] = self.failed_save_decisions
                    
                    # Checkpoint dosyasını geçici dizine yaz
                    checkpoint_name = os.path.basename(checkpoint_file)
                    temp_checkpoint = Path(self.temp_dir) / "istinaf_checkpoints" / checkpoint_name
                    temp_checkpoint.parent.mkdir(parents=True, exist_ok=True)
                    
                    with open(temp_checkpoint, 'w', encoding='utf-8') as f:
                        json.dump(checkpoint_data, f, ensure_ascii=False, indent=2)
                    
                    # pCloud'a yükle
                    if self.pcloud_enabled:
                        pcloud_checkpoint_path = f"{self.pcloud_checkpoint_path}/{checkpoint_name}"
                        with self.pcloud_lock:
                            self.pcloud_upload_file(temp_checkpoint, pcloud_checkpoint_path)
                except Exception as e:
                    pass  # Checkpoint hatası sessizce geç
            
            # Periyot sonuna kadar bekle
            period_elapsed = time.time() - period_start
            if period_elapsed < period_interval and period < num_periods - 1:
                time.sleep(period_interval - period_elapsed)
                period_start = time.time()
        
        # Kalan queue'yu kaydet (eğer varsa)
        if self.pending_saves:
            remaining_saved = 0
            while self.pending_saves:
                decision_data = None
                url = None
                try:
                    decision_data, url = self.pending_saves.pop(0)
                    if self.save_to_sqlite(decision_data, url):
                        saved_count += 1
                        remaining_saved += 1
                        if total_saved is not None:
                            total_saved[0] += 1
                except Exception as e:
                    if decision_data is not None and url is not None:
                        self.pending_saves.insert(0, (decision_data, url))
                    break
            
            if remaining_saved > 0:
                with self.print_lock:
                    print(f"  💾 Kalan {remaining_saved} karar kaydedildi")
        
        # Toplam süreyi kontrol et
        total_elapsed = time.time() - start_time
        if total_elapsed < wait_time:
            time.sleep(wait_time - total_elapsed)
        
        if saved_count > 0:
            with self.print_lock:
                print(f"  ✓ Bekleme sırasında toplam {saved_count} karar kaydedildi (Kalan: {len(self.pending_saves)} queue, {len(self.failed_save_decisions)} failed)")
        
        # Kalan sürede bozuk veritabanı dosyalarını kontrol et ve düzeltmeyi dene
        elapsed = time.time() - start_time
        remaining = wait_time - elapsed
        if remaining > 2:  # En az 2 saniye kaldıysa veritabanı kontrolü yap
            # P klasörü kaldırıldı - artık pCloud kullanılıyor
            # Veritabanı düzeltme işlemleri pCloud üzerinden yapılacak (gerekirse)
            pass
    
    def check_and_repair_corrupted_dbs(self, max_time=5):
        """P klasörü kaldırıldı - bu fonksiyon artık kullanılmıyor"""
        # pCloud kullanıldığı için bu fonksiyon devre dışı
        pass
    
    def reset_session(self):
        """Session'ı yeniden başlat ve yeni cookie al (captcha hatası için)"""
        import sys
        try:
            print("   🔄 Session yeniden başlatılıyor (cookie temizleniyor)...")
            sys.stdout.flush()
            
            # Eski session'ı kapat
            self.session.close()
            
            # Yeni session oluştur
            self.session = requests.Session()
            
            # Connection pooling için keep-alive ayarları
            adapter = requests.adapters.HTTPAdapter(
                pool_connections=20,
                pool_maxsize=20,
                max_retries=3,
                pool_block=False
            )
            self.session.mount('http://', adapter)
            self.session.mount('https://', adapter)
            
            # Headers'ı ayarla
            self.session.headers.update({
                'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/142.0.0.0 Safari/537.36',
                'Accept': 'text/html,application/json, */*',
                'Accept-Language': 'tr-TR,tr;q=0.9,en-US;q=0.8,en;q=0.7',
                'Accept-Encoding': 'gzip, deflate',
                'Content-Type': 'application/json; charset=UTF-8',
                'Origin': 'https://emsal.uyap.gov.tr',
                'Referer': 'https://emsal.uyap.gov.tr/',
                'X-Requested-With': 'XMLHttpRequest',
                'sec-ch-ua': '"Chromium";v="142", "Google Chrome";v="142", "Not_A Brand";v="99"',
                'sec-ch-ua-mobile': '?0',
                'sec-ch-ua-platform': '"Windows"',
                'sec-fetch-dest': 'empty',
                'sec-fetch-mode': 'cors',
                'sec-fetch-site': 'same-origin'
            })
            
            # Yeni cookie almak için ana sayfaya istek gönder
            initial_response = self.session.get(f"{self.base_url}/", timeout=10)
            if initial_response.status_code == 200:
                print("   ✓ Yeni cookie alındı")
                sys.stdout.flush()
                return True
            else:
                print(f"   ⚠ Yeni cookie alma uyarısı: {initial_response.status_code}")
                sys.stdout.flush()
                return False
        except Exception as e:
            print(f"   ⚠ Session yeniden başlatma hatası: {e}")
            sys.stdout.flush()
            return False
    
    # ========== Arama Fonksiyonları ==========
    
    def search(self, query: str) -> Optional[Dict]:
        """Arama yap ve sonuç sayısını al - emsal.uyap.gov.tr formatı"""
        import sys
        
        print(f"🔍 Arama yapılıyor: '{query}'...")
        sys.stdout.flush()
        
        # İlk sayfayı çekerek toplam sonuç sayısını al
        json_response = self.get_search_results(query, page=1, page_size=1)
        
        if not json_response:
            print("  ⚠ Arama sonucu alınamadı (None)")
            return None
        
        # Debug mesajı kaldırıldı
        # print(f"   [DEBUG] JSON Response alındı, keys: {list(json_response.keys()) if isinstance(json_response, dict) else 'Not a dict'}")
        
        # Metadata'dan captcha hatası kontrolü
        metadata = json_response.get('metadata', {})
        fmt_type = metadata.get('FMTY', '')
        fmte = metadata.get('FMTE', '')
        
        if fmt_type == 'ERROR' and 'DisplayCaptcha' in str(fmte):
            self.captcha_count += 1
            self.last_captcha_time = time.time()
            
            print(f"  ⚠ Captcha hatası (arama) - Toplam: {self.captcha_count}")
            print(f"  ⏸️  10 saniye bekleniyor (bekleyen kararlar kaydediliyor), sonra tekrar denenecek...")
            self.wait_with_save(10)
            
            # Session'ı yeniden başlat (yeni cookie al)
            self.reset_session()
            
            # Tekrar dene (recursive call)
            print(f"  🔄 Arama tekrar deneniyor...")
            return self.search(query)
        
        if 'data' in json_response:
            data = json_response.get('data', {})
            
            # None kontrolü
            if data is None:
                print("  ⚠ Data None, boş sonuç döndürülüyor")
                return None
            
            records_total = data.get('recordsTotal', 0)
            records_filtered = data.get('recordsFiltered', 0)
            
            print(f"\n📊 Arama Sonuçları ('{query}'):")
            print(f"  - Toplam Karar: {records_total:,}")
            print(f"  - Filtrelenmiş: {records_filtered:,}")
            sys.stdout.flush()
            
            return {
                'total': records_total,
                'filtered': records_filtered,
                'query': query
            }
        else:
            print(f"✗ Arama sonuçları alınamadı: 'data' anahtarı bulunamadı")
            print(f"   Response keys: {list(json_response.keys()) if isinstance(json_response, dict) else 'Not a dict'}")
            return None
    
    def get_search_results(self, query: str, page: int = 1, page_size: int = 10) -> Optional[Dict]:
        """Arama sonuçlarını al - emsal.uyap.gov.tr formatı (JSON)"""
        url = f"{self.base_url}/aramalist"
        payload = {
            "data": {
                "aranan": query,
                "arananKelime": query,
                "pageSize": page_size,
                "pageNumber": page
            }
        }
        
        try:
            # Session otomatik olarak JSESSIONID cookie'sini gönderir
            response = self.session.post(url, json=payload, timeout=30)
            
            # Response içeriğini kontrol et
            # Brotli encoding kontrolü
            content_encoding = response.headers.get('Content-Encoding', '').lower()
            
            if content_encoding == 'br':
                if BROTLI_AVAILABLE:
                    # Brotli ile sıkıştırılmış, manuel decode et
                    try:
                        response_text = brotli.decompress(response.content).decode('utf-8')
                    except Exception as e:
                        print(f"   ⚠ Brotli decode hatası: {e}")
                        import traceback
                        traceback.print_exc()
                        # Fallback: response.text kullan (ama bu da çalışmayabilir)
                        response_text = response.text
                else:
                    print(f"   ⚠ Brotli paketi yüklü değil! 'pip install brotli' çalıştırın.")
                    response_text = response.text
            else:
                response_text = response.text
            
            if response.status_code == 200:
                # Response boş mu kontrol et
                if not response_text or response_text.strip() == '':
                    print(f"✗ Response boş!")
                    return None
                
                try:
                    # JSON response döndür
                    json_data = json.loads(response_text)
                    
                    # Captcha kontrolü
                    metadata = json_data.get('metadata', {})
                    fmt_type = metadata.get('FMTY', '')
                    fmte = metadata.get('FMTE', '')
                    
                    if fmt_type == 'ERROR' and 'DisplayCaptcha' in str(fmte):
                        import time
                        self.captcha_count += 1
                        self.last_captcha_time = time.time()
                        
                        print(f"  ⚠ Captcha hatası (sayfa {page}) - Toplam: {self.captcha_count}")
                        print(f"  ⏸️  10 saniye bekleniyor (bekleyen kararlar kaydediliyor), sonra tekrar denenecek...")
                        self.wait_with_save(10)
                        
                        # Session'ı yeniden başlat (yeni cookie al)
                        self.reset_session()
                        
                        # Tekrar dene (recursive call)
                        print(f"  🔄 Sayfa {page} tekrar deneniyor...")
                        return self.get_search_results(query, page, page_size)
                    
                    return json_data
                except json.JSONDecodeError as json_err:
                    print(f"✗ JSON parse hatası: {json_err}")
                    print(f"   Response text (ilk 1000 karakter): {response_text[:1000]}")
                    print(f"   Response tam uzunluk: {response_length}")
                    # HTML response olabilir, kontrol et
                    if response_text.strip().startswith('<'):
                        print(f"   ⚠ Response HTML formatında görünüyor (hata sayfası olabilir)")
                    return None
            elif response.status_code == 404:
                print(f"  ⚠ Sayfa bulunamadı (404) - muhtemelen son sayfa")
                return None
            elif response.status_code == 429:
                print(f"  ⚠ Rate limit (429) - bekleniyor...")
                import time
                time.sleep(2)
                return None
            else:
                print(f"✗ Sonuç alma hatası: {response.status_code}")
                print(f"   Response Headers: {dict(response.headers)}")
                print(f"   Response Text (ilk 1000 karakter): {response_text[:1000]}")
                return None
        except Exception as e:
            print(f"✗ Sonuç alma hatası: {e}")
            import traceback
            traceback.print_exc()
            return None
    
    def parse_results(self, json_response: Dict) -> Tuple[List[Dict], int, int]:
        """Arama sonuçlarını parse et - emsal.uyap.gov.tr JSON formatı"""
        results = []
        try:
            # None kontrolü ekle
            if json_response is None:
                print("  ⚠ JSON response None, boş sonuç döndürülüyor")
                return [], 0, 0
            
            # Response formatı: {"data": {"data": [...], "recordsTotal": ..., "recordsFiltered": ...}}
            if not json_response or 'data' not in json_response:
                return [], 0, 0
            
            data = json_response.get('data', {})
            if data is None:
                print("  ⚠ Data None, boş sonuç döndürülüyor")
                return [], 0, 0
            
            items = data.get('data', [])
            
            for item in items:
                try:
                    # Karar bilgilerini çıkar
                    karar_id = item.get('id', '')
                    daire = item.get('daire', '')
                    esas_no = item.get('esasNo', '')
                    karar_no = item.get('kararNo', '')
                    karar_tarihi = item.get('kararTarihi', '')
                    durum = item.get('durum', '')
                    
                    # Başlık oluştur
                    title = f"{daire} - E. {esas_no} K. {karar_no} T. {karar_tarihi}"
                    
                    # URL oluştur (id ile - karar detay endpoint'ini öğrenmemiz gerekebilir)
                    # Şimdilik id'yi URL olarak kullanıyoruz
                    url = f"{self.base_url}/karar/{karar_id}"  # Veya başka bir format olabilir
                    
                    results.append({
                        'id': karar_id,
                        'title': title,
                        'url': url,
                        'url_full': url,  # Tam URL
                        'daire': daire,
                        'esasNo': esas_no,
                        'kararNo': karar_no,
                        'kararTarihi': karar_tarihi,
                        'durum': durum,
                        'abstract': f"Esas: {esas_no}, Karar: {karar_no}, Tarih: {karar_tarihi}, Durum: {durum}"
                    })
                except Exception as e:
                    print(f"  ⚠ Parse hatası (item): {e}")
                    continue
            
            # Toplam kayıt sayısını döndür (metadata için)
            records_total = data.get('recordsTotal', 0)
            records_filtered = data.get('recordsFiltered', 0)
            
            return results, records_total, records_filtered
            
        except Exception as e:
            print(f"✗ Parse hatası: {e}")
            import traceback
            traceback.print_exc()
            return [], 0, 0
    
    # ========== Karar İndirme ==========
    
    def get_decision_detail(self, url: str, retry_count: int = 0) -> Optional[Dict]:
        """Karar detayını al - emsal.uyap.gov.tr formatı"""
        import time
        start_time = time.time()
        
        try:
            # URL'den karar ID'sini çıkar
            # Format: https://emsal.uyap.gov.tr/karar/{id}
            karar_id = url.split('/')[-1] if '/' in url else url
            
            # Karar detay endpoint'i: GET /getDokuman?id={id}
            detail_url = f"{self.base_url}/getDokuman"
            params = {'id': karar_id}
            
            # GET isteği gönder
            response = self.session.get(detail_url, params=params, timeout=30)
            
            # Brotli decode kontrolü
            content_encoding = response.headers.get('Content-Encoding', '').lower()
            
            if content_encoding == 'br' and BROTLI_AVAILABLE:
                try:
                    response_text = brotli.decompress(response.content).decode('utf-8')
                except Exception as e:
                    print(f"   ⚠ Brotli decode hatası: {e}")
                    response_text = response.text
            else:
                response_text = response.text
            
            if response.status_code == 200:
                try:
                    # JSON response parse et
                    json_data = json.loads(response_text)
                    
                    # Metadata'dan hata kontrolü yap
                    metadata = json_data.get('metadata', {})
                    fmt_type = metadata.get('FMTY', '')
                    fmc = metadata.get('FMC', '')
                    fmte = metadata.get('FMTE', '')
                    
                    # Captcha hatası kontrolü
                    if fmt_type == 'ERROR' and 'DisplayCaptcha' in str(fmte):
                        import time
                        self.captcha_count += 1
                        self.last_captcha_time = time.time()
                        
                        print(f"  ⚠ Captcha hatası (ID: {karar_id}) - Toplam: {self.captcha_count}")
                        print(f"  ⏸️  10 saniye bekleniyor (bekleyen kararlar kaydediliyor), sonra tekrar denenecek...")
                        self.wait_with_save(10)
                        
                        # Session'ı yeniden başlat (yeni cookie al)
                        self.reset_session()
                        
                        print(f"  🔄 Tekrar deneniyor (ID: {karar_id})...")
                        # Recursive call - tekrar dene (sınırsız deneme)
                        return self.get_decision_detail(url, retry_count=retry_count + 1)
                    
                    # Genel hata kontrolü
                    if fmt_type == 'ERROR':
                        print(f"  ⚠ Sunucu hatası (ID: {karar_id}): {fmc}")
                        if fmte:
                            print(f"   Mesaj: {fmte[:100]}")
                        return None
                    
                    # Response formatı: {"data": "<html>...</html>", "metadata": {...}}
                    html_content = json_data.get('data', '')
                    
                    if not html_content:
                        print(f"  ✗ Karar içeriği boş (ID: {karar_id})")
                        # Debug için response'un tamamını kontrol et
                        print(f"   JSON Response Keys: {list(json_data.keys()) if isinstance(json_data, dict) else 'Not a dict'}")
                        print(f"   Response text (ilk 500 karakter): {response_text[:500]}")
                        # Eğer 'data' key'i varsa ama boşsa
                        if 'data' in json_data:
                            data_value = json_data['data']
                            print(f"   Data type: {type(data_value)}, Data value: {str(data_value)[:200]}")
                        return None
                    
                    # HTML içeriğini parse et
                    soup = BeautifulSoup(html_content, 'html.parser')
                    
                    # Başlık çıkar (HTML'den)
                    title = ""
                    title_tag = soup.find('title')
                    if title_tag:
                        title = title_tag.get_text(strip=True)
                    
                    # Eğer title yoksa, body içindeki ilk başlığı al
                    if not title:
                        # HTML içinde "KARAR" kelimesini içeren başlık ara
                        body = soup.find('body')
                        if body:
                            # Font tag'lerinden başlık çıkar
                            fonts = body.find_all('font')
                            for font in fonts:
                                text = font.get_text(strip=True)
                                if 'KARAR' in text or 'ESAS NO' in text:
                                    # İlk satırları başlık olarak al
                                    lines = text.split('\n')[:5]
                                    title = ' '.join([l.strip() for l in lines if l.strip()])[:200]
                                    break
                    
                    # İçerik çıkar (body'den)
                    content = ""
                    body = soup.find('body')
                    if body:
                        # HTML tag'lerini kaldır, sadece metni al
                        content = body.get_text(separator='\n', strip=True)
                    
                    # Eğer içerik yoksa HTML'i direkt kullan
                    if not content or len(content.strip()) < 100:
                        content = html_content
                    
                    # Temizleme devre dışı - içerik olduğu gibi kaydedilecek
                    # content = self._clean_decision_content(content)
                    
                    # Metadata
                    metadata = json_data.get('metadata', {})
                    metadata['id'] = karar_id
                    
                    result = {
                        'title': title or f"Karar {karar_id}",
                        'url': url,
                        'content': content,
                        'metadata': metadata,
                        'legislation': []
                    }
                    
                    elapsed_time = time.time() - start_time
                    print(f"  ⏱️  Karar indirme süresi: {elapsed_time:.2f} saniye")
                    
                    return result
                    
                except json.JSONDecodeError as json_err:
                    print(f"  ✗ JSON parse hatası: {json_err}")
                    print(f"   Response text (ilk 500 karakter): {response_text[:500]}")
                    return None
                except Exception as e:
                    print(f"  ✗ Parse hatası: {e}")
                    import traceback
                    traceback.print_exc()
                    return None
            else:
                print(f"  ✗ Karar detayı hatası: {response.status_code}")
                print(f"   Response: {response_text[:200]}")
                return None
                
        except Exception as e:
            print(f"  ✗ Karar detayı hatası: {e}")
            import traceback
            traceback.print_exc()
            return None
    
    # ========== SQLite + FTS5 İşlemleri ==========
    
    def _clean_decision_content(self, content: str) -> str:
        """Karar içeriğinden gereksiz metadata bilgilerini temizle"""
        if not content:
            return content
        
        # Önce tüm içeriği tek bir string olarak işle (satır satır değil)
        # Karar metninin başındaki gereksiz kısmı kaldır
        
        # 1. T.C. ile başlayan ve mahkeme bilgilerini içeren kısmı kaldır (çok geniş pattern)
        # Örnek: "T.C.İSTANBULBÖLGE ADLİYE MAHKEMESİ3. HUKUK DAİRESİESAS NO : 2019/754KARAR NO : 2019/1138"
        # Bu pattern, T.C. ile başlayıp KARAR NO'ya kadar olan tüm kısmı yakalar (satır sınırı olmadan)
        content = re.sub(
            r'T\.C\..*?BÖLGE\s*ADLİYE\s*MAHKEMESİ.*?KARAR\s*NO\s*:.*?',
            '',
            content,
            flags=re.IGNORECASE | re.DOTALL
        )
        
        # 1b. Eğer hala T.C. ile başlayan kısımlar varsa (daha basit pattern, satır sınırı olmadan)
        content = re.sub(
            r'T\.C\..*?BÖLGE\s*ADLİYE\s*MAHKEMESİ.*?ESAS\s*NO.*?KARAR\s*NO.*?',
            '',
            content,
            flags=re.IGNORECASE | re.DOTALL
        )
        
        # 1c. T.C. ile başlayıp HUKUK DAİRESİ içeren ve ESAS NO/KARAR NO içeren her şeyi kaldır
        content = re.sub(
            r'T\.C\..*?HUKUK\s*DAİRESİ.*?(?:ESAS\s*NO|KARAR\s*NO).*?',
            '',
            content,
            flags=re.IGNORECASE | re.DOTALL
        )
        
        # 2. "T Ü R K M İ L L E T İ A D I N A K A R A R" gibi boşluklu başlıkları kaldır
        # Hem boşluklu hem de boşluksuz versiyonları yakala (satır sınırı olmadan)
        content = re.sub(
            r'T\s*Ü\s*R\s*K\s*M\s*İ\s*L\s*L\s*E\s*T\s*İ\s*A\s*D\s*I\s*N\s*A\s*K\s*A\s*R\s*A\s*R.*?',
            '',
            content,
            flags=re.IGNORECASE | re.DOTALL
        )
        # Boşluksuz versiyon (satır sınırı olmadan)
        content = re.sub(
            r'TÜRKMİLLETİADINAKARAR.*?',
            '',
            content,
            flags=re.IGNORECASE | re.DOTALL
        )
        
        # 3. "İNCELENEN KARARINMAHKEMESİ" ve "ARA KA" içeren kısımları kaldır
        # Aralarındaki tüm karakterleri de yakala (satır sınırı olmadan)
        content = re.sub(
            r'İNCELENEN\s*KARARINMAHKEMESİ.*?ARA\s*KA.*?',
            '',
            content,
            flags=re.IGNORECASE | re.DOTALL
        )
        # Sadece "İNCELENEN KARARINMAHKEMESİ" içeren kısımları da kaldır (satır sınırı olmadan)
        content = re.sub(
            r'İNCELENEN\s*KARARINMAHKEMESİ.*?',
            '',
            content,
            flags=re.IGNORECASE | re.DOTALL
        )
        # Sadece "ARA KA" içeren kısımları da kaldır (satır sınırı olmadan)
        content = re.sub(
            r'ARA\s*KA.*?',
            '',
            content,
            flags=re.IGNORECASE | re.DOTALL
        )
        
        # İçeriğin başından "Id:" kısmına kadar olan kısmı kaldır (EN ÖNCE BU)
        # İçerik "Id:" ile başlamalı (Id: satırı dahil)
        # Bu, URL, Fmty, Fmc, Fmte, Fmu, Ptid, Tid, Sid gibi tüm metadata'yı kaldırır
        if 'Id:' in content or 'ID:' in content.upper():
            # "Id:" ile başlayan kısmı bul ve ondan itibaren al
            match = re.search(r'(Id\s*:.*)', content, re.IGNORECASE | re.DOTALL)
            if match and match.group(1).strip():
                content = match.group(1).strip()
        
        # 4. URL ve metadata bilgilerini kaldır (Id: sonrası kalan varsa)
        content = re.sub(
            r'URL\s*:\s*https?://emsal\.uyap\.gov\.tr[^\n]*',
            '',
            content,
            flags=re.IGNORECASE
        )
        
        # 5. Fmty, Fmc, Fmte, Fmu, Ptid, Tid, Sid, Id gibi metadata satırlarını kaldır (Id: sonrası kalan varsa)
        metadata_patterns = [
            r'Fmty\s*:\s*[^\n]*',
            r'Fmc\s*:\s*[^\n]*',
            r'Fmte\s*:\s*[^\n]*',
            r'Fmu\s*:\s*[^\n]*',
            r'Ptid\s*:\s*[^\n]*',
            r'Tid\s*:\s*[^\n]*',
            r'Sid\s*:\s*[^\n]*',
            r'Id\s*:\s*[^\n]*',  # Id: satırını da kaldır
            r'İşlem başarıyla gerçekleştirildi[^\n]*',
            r'ADALET_SUCCESS[^\n]*',
            r'^SUCCESS$',
            r'^None$',
        ]
        
        for pattern in metadata_patterns:
            content = re.sub(pattern, '', content, flags=re.IGNORECASE | re.MULTILINE)
        
        # İçeriğin başından "Id:" kısmına kadar olan kısmı kaldır (EN ÖNCE BU - EN ÖNCELİKLİ)
        # "Id:" satırı da metadata'dan geliyor, o yüzden onu da kaldırıp sonrasını al
        # Bu, URL, Fmty, Fmc, Fmte, Fmu, Ptid, Tid, Sid, Id gibi tüm metadata'yı kaldırır
        if 'Id:' in content or 'ID:' in content.upper():
            # "Id:" satırını da kaldır, sadece sonrasını al
            match = re.search(r'Id\s*:\s*[^\n]*(?:\n|$)(.*)', content, re.IGNORECASE | re.DOTALL)
            if match and match.group(1).strip():
                content = match.group(1).strip()
            else:
                # Eğer yeni satır yoksa, "Id:" sonrasındaki tüm karakterleri al
                match = re.search(r'Id\s*:\s*(.+)', content, re.IGNORECASE | re.DOTALL)
                if match and match.group(1).strip():
                    content = match.group(1).strip()
        
        # Eğer "Id:" yoksa, içeriğin başındaki gereksiz kısımları temizle
        # "ARA KA" sonrası gerçek içerik başlıyor, o yüzden "ARA KA" sonrasını al
        if 'ARA KA' in content.upper() or 'ARAKA' in content.upper().replace(' ', ''):
            # "ARA KA" sonrasındaki içeriği al (yeni satır varsa ondan sonrasını, yoksa direkt sonrasını)
            match = re.search(r'ARA\s*KA[^\n]*(?:\n|$)(.*)', content, re.IGNORECASE | re.DOTALL)
            if match and match.group(1).strip():
                content = match.group(1).strip()
            else:
                # Eğer yeni satır yoksa, "ARA KA" sonrasındaki tüm karakterleri al
                match = re.search(r'ARA\s*KA(.+)', content, re.IGNORECASE | re.DOTALL)
                if match and match.group(1).strip():
                    content = match.group(1).strip()
        
        # Eğer "İNCELENEN KARARIN" varsa, ondan sonrasını al (gerçek içerik genellikle buradan sonra başlar)
        elif 'İNCELENEN KARARIN' in content.upper() or 'İNCELENENKARARIN' in content.upper().replace(' ', ''):
            # "İNCELENEN KARARIN" sonrasındaki içeriği al
            # Önce "MAHKEMESİ:" satırını bul, ondan sonrası gerçek içerik
            match = re.search(r'İNCELENEN\s*KARARIN[^\n]*MAHKEMESİ\s*:\s*[^\n]*(?:\n|$)(.*)', content, re.IGNORECASE | re.DOTALL)
            if match and match.group(1).strip():
                content = match.group(1).strip()
            else:
                # Eğer "MAHKEMESİ:" yoksa, sadece "İNCELENEN KARARIN" sonrasını al
                match = re.search(r'İNCELENEN\s*KARARIN[^\n]*(?:\n|$)(.*)', content, re.IGNORECASE | re.DOTALL)
                if match and match.group(1).strip():
                    content = match.group(1).strip()
        
        # Eğer hala T.C. ile başlıyorsa, "İNCELENEN" sonrasını al
        elif content.strip().upper().startswith('T.C.'):
            match = re.search(r'İNCELENEN[^\n]*(?:\n|$)(.*)', content, re.IGNORECASE | re.DOTALL)
            if match and match.group(1).strip():
                content = match.group(1).strip()
        
        # Eğer içerik sadece karar numarası ile başlıyorsa (örn: "2021/540"), "T Ü R K M İ L L E T İ" sonrasını al
        elif re.match(r'^\d{4}/\d+', content.strip()):
            # "T Ü R K M İ L L E T İ" ve "İ S T İ N A F K A R A R I" sonrasını al
            match = re.search(r'(?:T\s*Ü\s*R\s*K\s*M\s*İ\s*L\s*L\s*E\s*T\s*İ\s*A\s*D\s*I\s*N\s*A|İ\s*S\s*T\s*İ\s*N\s*A\s*F\s*K\s*A\s*R\s*A\s*R\s*I)[^\n]*(?:\n|$)(.*)', content, re.IGNORECASE | re.DOTALL)
            if match and match.group(1).strip():
                content = match.group(1).strip()
            # Eğer "İNCELENEN KARARIN" varsa, ondan sonrasını al
            elif 'İNCELENEN KARARIN' in content.upper():
                match = re.search(r'İNCELENEN\s*KARARIN[^\n]*MAHKEMESİ\s*:\s*[^\n]*(?:\n|$)(.*)', content, re.IGNORECASE | re.DOTALL)
                if match and match.group(1).strip():
                    content = match.group(1).strip()
                else:
                    match = re.search(r'İNCELENEN\s*KARARIN[^\n]*(?:\n|$)(.*)', content, re.IGNORECASE | re.DOTALL)
                    if match and match.group(1).strip():
                        content = match.group(1).strip()
        
        # Şimdi satır satır işle
        lines = content.split('\n')
        cleaned_lines = []
        skip_next_empty = False
        
        for line in lines:
            line_stripped = line.strip()
            
            # Boş satırları koru ama fazla boş satırları azalt
            if not line_stripped:
                if not skip_next_empty:
                    cleaned_lines.append('')
                    skip_next_empty = True
                continue
            
            skip_next_empty = False
            
            # Kalan gereksiz pattern'leri kontrol et
            should_skip = False
            
            # T.C. ile başlayan ve mahkeme bilgilerini içeren satırlar (daha geniş pattern)
            if re.search(r'^T\.C\.', line_stripped, re.IGNORECASE):
                # BÖLGE ADLİYE MAHKEMESİ içeriyorsa ve ESAS NO veya KARAR NO varsa atla
                if re.search(r'BÖLGE\s*ADLİYE\s*MAHKEMESİ', line_stripped, re.IGNORECASE):
                    if re.search(r'ESAS\s*NO|KARAR\s*NO', line_stripped, re.IGNORECASE):
                        should_skip = True
                # Sadece T.C. ile başlayıp mahkeme bilgileri içeren kısa satırlar
                elif len(line_stripped) < 500 and re.search(r'ESAS\s*NO|KARAR\s*NO|HUKUK\s*DAİRESİ', line_stripped, re.IGNORECASE):
                    should_skip = True
            
            # "T Ü R K M İ L L E T İ A D I N A K A R A R" içeren satırlar
            if re.search(r'T\s*Ü\s*R\s*K\s*M\s*İ\s*L\s*L\s*E\s*T\s*İ\s*A\s*D\s*I\s*N\s*A\s*K\s*A\s*R\s*A\s*R', line_stripped, re.IGNORECASE):
                should_skip = True
            if 'TÜRKMİLLETİADINAKARAR' in line_stripped.upper().replace(' ', ''):
                should_skip = True
            
            # "İNCELENEN KARARINMAHKEMESİ" veya "ARA KA" içeren satırlar
            if 'İNCELENEN KARARINMAHKEMESİ' in line_stripped or 'İNCELENENKARARINMAHKEMESİ' in line_stripped.upper().replace(' ', ''):
                should_skip = True
            if 'ARA KA' in line_stripped or 'ARAKA' in line_stripped.upper().replace(' ', ''):
                should_skip = True
            
            # Metadata kalıntıları (Id: dahil)
            if re.search(r'^(URL|Fmty|Fmc|Fmte|Fmu|Ptid|Tid|Sid|Id)\s*:', line_stripped, re.IGNORECASE):
                should_skip = True
            
            if re.search(r'https?://emsal\.uyap\.gov\.tr', line_stripped, re.IGNORECASE):
                should_skip = True
            
            if should_skip:
                continue
            
            cleaned_lines.append(line)
        
        # Temizlenmiş içeriği birleştir
        cleaned_content = '\n'.join(cleaned_lines)
        
        # Fazla boş satırları temizle (3'ten fazla ardışık boş satırı 2'ye indir)
        cleaned_content = re.sub(r'\n{4,}', '\n\n\n', cleaned_content)
        
        # Başındaki ve sonundaki boşlukları temizle
        cleaned_content = cleaned_content.strip()
        
        return cleaned_content
    
    def extract_court_info(self, url: str) -> tuple:
        """
        URL'den mahkeme türü ve mahkeme adını çıkar - emsal.uyap.gov.tr formatı
        Returns: (court_type, court_name) veya (None, None)
        """
        if not url:
            return (None, None)
        
        # Base URL'i çıkar
        base_url = "https://emsal.uyap.gov.tr/"
        if url.startswith(base_url):
            relative_path = url[len(base_url):]
        else:
            relative_path = url
        
        # Karar detay URL'sinden mahkeme bilgisi çıkarılamaz
        # Bunun yerine parse_results'tan gelen 'daire' bilgisini kullanacağız
        # Şimdilik varsayılan değerler
        court_type = 'istinaf'
        court_name = 'unknown'
        
        return (court_type, court_name)
    
    def get_pcloud_path(self, decision_data: Dict) -> str:
        """Metadata'dan pCloud path'i oluştur"""
        metadata = decision_data.get('metadata', {})
        daire = metadata.get('daire', '') or decision_data.get('daire', '')
        
        # Varsayılan değerler (pcloud_base_path zaten 'EVG_data/istinaf/Bölge Adliye Mahkemesi' içeriyor)
        # Bu yüzden sadece şehir ve daire ekliyoruz
        folder_parts = ['unknown', 'unknown']
        
        if daire:
            if 'Bölge Adliye Mahkemesi' in daire:
                sehir_match = re.match(r'^([A-Za-zğüşıöçĞÜŞİÖÇ\s]+?)\s+Bölge Adliye Mahkemesi', daire)
                if sehir_match:
                    sehir = sehir_match.group(1).strip()
                    folder_parts[0] = f"{sehir} Bölge Adliye Mahkemesi"
                
                daire_match = re.search(r'(\d+)\.\s*Hukuk Dairesi', daire)
                if daire_match:
                    daire_no = daire_match.group(1)
                    folder_parts[1] = f"{daire_no}. Hukuk Dairesi"
        
        # pCloud path: EVG_data/istinaf/Bölge Adliye Mahkemesi/{Şehir}/{Daire}/decisions.db
        # pcloud_base_path zaten 'EVG_data/istinaf/Bölge Adliye Mahkemesi' içeriyor
        path_parts = [self.pcloud_base_path]
        for part in folder_parts:
            part_clean = re.sub(r'[<>:"/\\|?*]', '_', part)
            path_parts.append(part_clean)
        
        path_parts.append('decisions.db')
        return '/'.join(path_parts)
    
    def get_temp_db_path(self, pcloud_path: str) -> Path:
        """pCloud path'inden geçici dosya path'i oluştur"""
        # pCloud path'ini geçici dosya path'ine çevir
        path_parts = pcloud_path.split('/')
        temp_folder = Path(self.temp_dir) / "istinaf_pcloud"
        for part in path_parts[:-1]:  # Son kısım dosya adı
            temp_folder = temp_folder / part
        temp_folder.mkdir(parents=True, exist_ok=True)
        return temp_folder / path_parts[-1]
    
    def pcloud_download_checkpoint(self, checkpoint_name: str) -> Optional[Path]:
        """pCloud'dan checkpoint dosyasını indir"""
        pcloud_path = f"{self.pcloud_checkpoint_path}/{checkpoint_name}"
        temp_path = Path(self.temp_dir) / "istinaf_checkpoints" / checkpoint_name
        temp_path.parent.mkdir(parents=True, exist_ok=True)
        
        # pCloud'dan indir
        downloaded = self.pcloud_download_file(pcloud_path)
        if downloaded and downloaded.exists():
            return downloaded
        return None
    
    def pcloud_list_databases(self) -> List[str]:
        """pCloud'dan tüm decisions.db dosyalarının path'lerini al"""
        if not self.pcloud_enabled:
            return []
        
        if not self.pcloud_auth_token:
            if not self.pcloud_login():
                return []
        
        try:
            # Base path'ten başlayarak recursive olarak tüm decisions.db dosyalarını bul
            # pCloud API'si recursive listfolder desteklemiyor, manuel olarak tara
            db_paths = []
            
            # Önce base klasörü listele
            folder_id = self.pcloud_ensure_folder(self.pcloud_base_path)
            if folder_id is None:
                return []
            
            # Recursive olarak tüm alt klasörleri tara
            def scan_folder(folder_id: int, current_path: str):
                try:
                    response = requests.get(
                        f"{self.pcloud_api_url}/listfolder",
                        params={
                            'auth': self.pcloud_auth_token,
                            'folderid': folder_id
                        },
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
                            # Klasör - recursive olarak tara
                            scan_folder(item.get('folderid'), f"{current_path}/{item.get('name')}")
                        elif item.get('name') == 'decisions.db':
                            # decisions.db dosyası bulundu
                            db_paths.append(f"{current_path}/decisions.db")
                
                except Exception as e:
                    pass
            
            scan_folder(folder_id, self.pcloud_base_path)
            return db_paths
            
        except Exception as e:
            with self.print_lock:
                print(f"  ⚠ pCloud veritabanı listesi alınamadı: {e}")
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
            temp_path = self.get_temp_db_path(pcloud_path)
            
            # Dosya cache kontrolü (TTL ile)
            current_time = time.time()
            if pcloud_path in self.db_file_cache:
                cached_path, cached_time = self.db_file_cache[pcloud_path]
                # Cache geçerli mi kontrol et (TTL içinde ve dosya var mı)
                if cached_path.exists() and (current_time - cached_time) < self.db_cache_ttl:
                    # Cache geçerli, indirme yapma
                    return cached_path
            
            # pCloud'dan dosya indir
            # Önce dosyanın var olup olmadığını kontrol et
            path_parts = pcloud_path.split('/')
            file_name = path_parts[-1]
            folder_path = '/'.join(path_parts[:-1])
            
            # Klasör ID'sini al
            folder_id = self.pcloud_ensure_folder(folder_path)
            if folder_id is None:
                # Klasör yok, dosya da yok - yeni dosya oluşturulacak
                return temp_path
            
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
                return temp_path  # Hata varsa yeni dosya oluştur
            
            data = response.json()
            if data.get('result') != 0:
                return temp_path  # Dosya yok, yeni oluştur
            
            # Dosyayı bul
            contents = data.get('metadata', {}).get('contents', [])
            file_found = None
            for item in contents:
                if item.get('name') == file_name and item.get('isfolder', 0) == 0:
                    file_found = item
                    break
            
            if not file_found:
                return temp_path  # Dosya yok, yeni oluştur
            
            # Dosyayı indir (getfilelink + download)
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
                return temp_path
            
            download_data = download_response.json()
            if download_data.get('result') != 0:
                return temp_path
            
            # Download URL'den dosyayı indir
            hosts = download_data.get('hosts', [])
            path = download_data.get('path', '')
            if not hosts or not path:
                return temp_path
            
            download_url = f"https://{hosts[0]}{path}"
            file_response = requests.get(download_url, timeout=300)
            if file_response.status_code == 200:
                # Geçici dizine kaydet
                temp_path.parent.mkdir(parents=True, exist_ok=True)
                with open(temp_path, 'wb') as f:
                    f.write(file_response.content)
                # Cache'e ekle
                self.db_file_cache[pcloud_path] = (temp_path, current_time)
                return temp_path
            
            return temp_path
            
        except Exception as e:
            with self.print_lock:
                print(f"  ⚠ pCloud indirme hatası: {e}")
            return self.get_temp_db_path(pcloud_path)  # Hata durumunda yeni dosya path'i döndür
    
    def pcloud_login(self) -> bool:
        """pCloud'a email/password ile giriş yap (digest kullanarak)"""
        if not self.pcloud_enabled:
            return False
        
        if not self.pcloud_email or not self.pcloud_password:
            with self.print_lock:
                print("  ⚠ pCloud email/password bulunamadı. PCLOUD_EMAIL ve PCLOUD_PASSWORD environment variable'larını ayarlayın.")
            return False
        
        try:
            # 1. Digest bilgilerini al
            digest_response = requests.get(f"{self.pcloud_api_url}/getdigest", timeout=30)
            if digest_response.status_code != 200:
                with self.print_lock:
                    print(f"  ✗ pCloud digest hatası: HTTP {digest_response.status_code}")
                return False
            
            digest_data = digest_response.json()
            if digest_data.get('result') != 0:
                with self.print_lock:
                    print(f"  ✗ pCloud digest hatası: {digest_data.get('error', 'Bilinmeyen hata')}")
                return False
            
            digest = digest_data.get('digest')
            if not digest:
                with self.print_lock:
                    print("  ✗ pCloud digest alınamadı")
                return False
            
            # 2. Password hash oluştur: SHA1(password + SHA1(email.toLowerCase()) + digest)
            email_lower = self.pcloud_email.lower()
            email_hash = hashlib.sha1(email_lower.encode('utf-8')).hexdigest()
            password_digest = hashlib.sha1(
                (self.pcloud_password + email_hash + digest).encode('utf-8')
            ).hexdigest()
            
            # 3. Login yap
            response = requests.get(
                f"{self.pcloud_api_url}/userinfo",
                params={
                    'getauth': '1',
                    'logout': '1',
                    'username': self.pcloud_email,
                    'digest': digest,
                    'passworddigest': password_digest,
                    'authexpire': '31536000'  # 1 yıl
                },
                timeout=30
            )
            
            if response.status_code != 200:
                with self.print_lock:
                    print(f"  ✗ pCloud login hatası: HTTP {response.status_code}")
                return False
            
            data = response.json()
            if data.get('result') != 0:
                error_msg = data.get('error', 'Bilinmeyen hata')
                with self.print_lock:
                    print(f"  ✗ pCloud login hatası: {error_msg}")
                return False
            
            # Auth token'ı kaydet
            self.pcloud_auth_token = data.get('auth')
            if not self.pcloud_auth_token:
                with self.print_lock:
                    print("  ✗ pCloud login: auth token alınamadı")
                return False
            
            with self.print_lock:
                print("  ✅ pCloud login başarılı")
            return True
            
        except Exception as e:
            with self.print_lock:
                print(f"  ✗ pCloud login hatası: {e}")
            return False
    
    def pcloud_ensure_folder(self, folder_path: str) -> Optional[int]:
        """pCloud'ta klasör oluştur (yoksa) ve folder ID döndür"""
        if not self.pcloud_auth_token:
            if not self.pcloud_login():
                return None
        
        try:
            # Path'i parçalara ayır
            parts = [p for p in folder_path.split('/') if p]
            folder_id = 0  # Root folder (0 = root)
            
            for part in parts:
                # Mevcut klasörde bu isimde bir klasör var mı kontrol et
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
                    # Klasör içeriğini kontrol et
                    contents = data.get('metadata', {}).get('contents', [])
                    found = False
                    for item in contents:
                        if item.get('name') == part and item.get('isfolder', 0) == 1:
                            folder_id = item.get('folderid', 0)
                            found = True
                            break
                    
                    if not found:
                        # Klasör yok, oluştur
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
                            else:
                                with self.print_lock:
                                    print(f"  ⚠ pCloud klasör oluşturulamadı: {part}")
                                return None
                        else:
                            return None
                else:
                    # Listfolder başarısız, klasör oluşturmayı dene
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
                        else:
                            return None
                    else:
                        return None
            
            return folder_id
            
        except Exception as e:
            with self.print_lock:
                print(f"  ✗ pCloud klasör oluşturma hatası: {e}")
            return None
    
    def pcloud_upload_file(self, file_path: Path, pcloud_path: str) -> bool:
        """pCloud'a dosya yükle"""
        if not self.pcloud_enabled:
            return False
        
        if not self.pcloud_auth_token:
            if not self.pcloud_login():
                return False
        
        try:
            # Klasör yolunu ve dosya adını ayır
            path_parts = pcloud_path.split('/')
            file_name = path_parts[-1]
            folder_path = '/'.join(path_parts[:-1])
            
            # Klasörü oluştur
            folder_id = self.pcloud_ensure_folder(folder_path)
            if folder_id is None:
                return False
            
            # Dosyayı oku
            with open(file_path, 'rb') as f:
                file_data = f.read()
            
            # Upload isteği (form-data ile)
            files = {
                'file': (file_name, file_data, 'application/octet-stream')
            }
            
            # pCloud API'si uploadfile endpoint'i için form-data kullanır
            response = requests.post(
                f"{self.pcloud_api_url}/uploadfile",
                params={
                    'auth': self.pcloud_auth_token,
                    'folderid': str(folder_id),
                    'filename': file_name
                },
                files=files,
                timeout=300  # 5 dakika
            )
            
            if response.status_code != 200:
                with self.print_lock:
                    print(f"  ✗ pCloud upload hatası: HTTP {response.status_code}")
                return False
            
            data = response.json()
            if data.get('result') != 0:
                error_msg = data.get('error', 'Bilinmeyen hata')
                with self.print_lock:
                    print(f"  ✗ pCloud upload hatası: {error_msg}")
                return False
            
            return True
            
        except Exception as e:
            with self.print_lock:
                print(f"  ✗ pCloud upload hatası: {e}")
            return False
    
    def get_db_connection(self, pcloud_path: str):
        """pCloud'dan veritabanını indir, geçici dizinde aç ve bağlantı döndür"""
        # Bağlantı cache kontrolü (pCloud path'e göre)
        if pcloud_path in self.db_connections:
            try:
                # Hızlı test
                self.db_connections[pcloud_path].execute("SELECT 1")
                return self.db_connections[pcloud_path], self.db_locks[pcloud_path]
            except:
                # Bozuk, cache'den çıkar
                try:
                    self.db_connections[pcloud_path].close()
                except:
                    pass
                del self.db_connections[pcloud_path]
                if pcloud_path in self.db_locks:
                    del self.db_locks[pcloud_path]
        
        # Dosya cache kontrolü (TTL ile)
        temp_path = self.get_temp_db_path(pcloud_path)
        current_time = time.time()
        
        if pcloud_path in self.db_file_cache:
            cached_path, cached_time = self.db_file_cache[pcloud_path]
            # Cache geçerli mi kontrol et (TTL içinde ve dosya var mı)
            if cached_path.exists() and (current_time - cached_time) < self.db_cache_ttl:
                # Cache geçerli, kullan
                temp_path = cached_path
            else:
                # Cache geçersiz, pCloud'dan indir
                temp_path = self.pcloud_download_file(pcloud_path)
                if temp_path and temp_path.exists():
                    self.db_file_cache[pcloud_path] = (temp_path, current_time)
                else:
                    temp_path = self.get_temp_db_path(pcloud_path)
                    self.db_file_cache[pcloud_path] = (temp_path, current_time)
        else:
            # Cache yok, pCloud'dan indir
            temp_path = self.pcloud_download_file(pcloud_path)
            if temp_path is None:
                temp_path = self.get_temp_db_path(pcloud_path)
            if temp_path.exists():
                self.db_file_cache[pcloud_path] = (temp_path, current_time)
            else:
                self.db_file_cache[pcloud_path] = (temp_path, current_time)
        
        # Bağlantı oluştur
        conn = sqlite3.connect(str(temp_path), check_same_thread=False)
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")
        self._create_tables(conn)
        
        # Cache'e ekle
        self.db_connections[pcloud_path] = conn
        self.db_locks[pcloud_path] = threading.Lock()
        
        return conn, self.db_locks[pcloud_path]
    
    def _create_tables(self, conn):
        """Tablo ve FTS5 indeksleri oluştur"""
        cursor = conn.cursor()
        
        # Veritabanı bütünlüğünü kontrol et (FTS5 oluşturmadan önce)
        try:
            cursor.execute("PRAGMA integrity_check")
            integrity_result = cursor.fetchone()
            if integrity_result and integrity_result[0] != 'ok':
                with self.print_lock:
                    print(f"  ⚠ Veritabanı bütünlük kontrolü başarısız: {integrity_result[0]}")
                # WAL checkpoint yap
                try:
                    cursor.execute("PRAGMA wal_checkpoint(TRUNCATE)")
                    conn.commit()
                    # Tekrar kontrol et
                    cursor.execute("PRAGMA integrity_check")
                    integrity_result = cursor.fetchone()
                    if integrity_result and integrity_result[0] != 'ok':
                        with self.print_lock:
                            print(f"  ⚠ Veritabanı hala bozuk, FTS5 oluşturulamayacak")
                except:
                    pass
        except:
            pass
        
        # Ana tablo
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS decisions (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                title TEXT NOT NULL,
                url TEXT UNIQUE NOT NULL,
                content TEXT,
                metadata_json TEXT,
                legislation_json TEXT,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        
        # Normal indeksler
        cursor.execute("CREATE INDEX IF NOT EXISTS idx_url ON decisions(url)")
        cursor.execute("CREATE INDEX IF NOT EXISTS idx_created_at ON decisions(created_at)")
        
        # FTS5 oluşturma devre dışı bırakıldı (kullanıcı isteği üzerine)
        # FTS5 tablosu ve trigger'ları oluşturulmayacak
        
        # Trigger'lar yukarıda oluşturuldu, burada tekrar oluşturmaya gerek yok
        conn.commit()
    
    def check_url_in_db(self, url: str, decision_data: Optional[Dict] = None, result_dict: Optional[Dict] = None) -> bool:
        """URL'nin pCloud'daki veritabanında olup olmadığını kontrol et"""
        if not url:
            return False
        
        # URL'yi temizle (base URL'i çıkar)
        base_url = "https://emsal.uyap.gov.tr/"
        if url.startswith(base_url):
            url = url[len(base_url):]
        
        # decision_data varsa, sadece ilgili veritabanını kontrol et
        if decision_data:
            try:
                pcloud_path = self.get_pcloud_path(decision_data)
                conn, lock = self.get_db_connection(pcloud_path)
                with lock:
                    cursor = conn.cursor()
                    cursor.execute("SELECT id FROM decisions WHERE url = ?", (url,))
                    result = cursor.fetchone()
                    if result:
                        return True
            except:
                pass
            return False
        
        # result_dict varsa (search result'tan gelen), daire bilgisinden path oluştur
        if result_dict:
            try:
                # result_dict'ten daire bilgisini al
                daire = result_dict.get('daire', '')
                if not daire:
                    # daire bilgisi yoksa kontrol edemeyiz
                    return False
                
                # Geçici bir decision_data oluştur
                temp_decision_data = {'metadata': {'daire': daire}}
                pcloud_path = self.get_pcloud_path(temp_decision_data)
                temp_path = self.get_temp_db_path(pcloud_path)
                
                # Önce pCloud'da dosyanın var olup olmadığını kontrol et
                # (get_db_connection dosya yoksa boş veritabanı oluşturur, bu yüzden önce kontrol etmeliyiz)
                if not self.pcloud_enabled:
                    return False
                
                if not self.pcloud_auth_token:
                    if not self.pcloud_login():
                        return False
                
                # pCloud'dan dosya var mı kontrol et
                path_parts = pcloud_path.split('/')
                file_name = path_parts[-1]
                folder_path = '/'.join(path_parts[:-1])
                
                folder_id = self.pcloud_ensure_folder(folder_path)
                if folder_id is None:
                    return False  # Klasör yok, dosya da yok
                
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
                    return False  # Hata, dosya yok sayılır
                
                data = response.json()
                if data.get('result') != 0:
                    return False  # Dosya yok
                
                # Dosyayı bul
                contents = data.get('metadata', {}).get('contents', [])
                file_found = False
                for item in contents:
                    if item.get('name') == file_name and item.get('isfolder', 0) == 0:
                        file_found = True
                        break
                
                if not file_found:
                    return False  # Dosya pCloud'da yok
                
                # Dosya var, şimdi veritabanını indir ve kontrol et
                conn, lock = self.get_db_connection(pcloud_path)
                with lock:
                    cursor = conn.cursor()
                    # Veritabanında karar var mı kontrol et
                    cursor.execute("SELECT id FROM decisions WHERE url = ?", (url,))
                    result = cursor.fetchone()
                    if result:
                        return True
            except Exception as e:
                # Hata durumunda False döndür (karar yok sayılır, indirilecek)
                # Debug için hata mesajını yazdır (sadece önemli hatalar için)
                if "timeout" not in str(e).lower() and "connection" not in str(e).lower():
                    with self.print_lock:
                        print(f"  ⚠ URL kontrol hatası ({url[:50]}...): {e}")
                return False
            return False
        
        # decision_data ve result_dict yoksa, tüm veritabanlarını kontrol et (pCloud'dan metadata al)
        # Bu işlem yavaş olabilir, bu yüzden sadece gerekli durumlarda kullanılmalı
        # Şimdilik False döndür (tüm veritabanlarını taramak çok yavaş olur)
        return False
    
    def get_decision_from_db(self, url: str, decision_data: Optional[Dict] = None) -> Optional[Dict]:
        """pCloud'daki veritabanından kararı oku"""
        if not url:
            return None
        
        try:
            # URL'yi temizle (base URL'i çıkar)
            base_url = "https://emsal.uyap.gov.tr/"
            if url.startswith(base_url):
                url = url[len(base_url):]
            
            # decision_data varsa, sadece ilgili veritabanını kontrol et
            if decision_data:
                try:
                    pcloud_path = self.get_pcloud_path(decision_data)
                    conn, lock = self.get_db_connection(pcloud_path)
                    with lock:
                        cursor = conn.cursor()
                        cursor.execute("SELECT title, url, content, metadata_json, legislation_json FROM decisions WHERE url = ?", (url,))
                        row = cursor.fetchone()
                        if row:
                            return {
                                'title': row[0],
                                'url': row[1],
                                'content': row[2],
                                'metadata': json.loads(row[3]) if row[3] else {},
                                'legislation': json.loads(row[4]) if row[4] else []
                            }
                except:
                    pass
                return None
            
            # decision_data yoksa, tüm veritabanlarını kontrol et (pCloud'dan listele)
            # Bu işlem yavaş olabilir, bu yüzden sadece gerekli durumlarda kullanılmalı
            db_paths = self.pcloud_list_databases()
            for pcloud_path in db_paths:
                try:
                    conn, lock = self.get_db_connection(pcloud_path)
                    with lock:
                        cursor = conn.cursor()
                        cursor.execute("SELECT title, url, content, metadata_json, legislation_json FROM decisions WHERE url = ?", (url,))
                        row = cursor.fetchone()
                        if row:
                            return {
                                'title': row[0],
                                'url': row[1],
                                'content': row[2],
                                'metadata': json.loads(row[3]) if row[3] else {},
                                'legislation': json.loads(row[4]) if row[4] else []
                            }
                except:
                    continue
            
            return None
        except Exception as e:
            return None
    
    def save_to_sqlite(self, decision_data: Dict, url: str = None) -> bool:
        """Kararı pCloud'daki SQLite'a kaydet (FTS5 ile) - Tek kayıt"""
        # URL'yi önce temizle (exception bloğunda kullanılacak)
        check_url = url or decision_data.get('url', '')
        base_url = "https://emsal.uyap.gov.tr/"
        if check_url.startswith(base_url):
            check_url = check_url[len(base_url):]
        
        pcloud_path = None
        temp_path = None
        content = None
        
        try:
            # İçerik kontrolü
            content = decision_data.get('content', '')
            if not content or content == "İçerik alınamadı" or len(content.strip()) < 100:
                with self.print_lock:
                    print(f"  ⚠ İçerik geçersiz, kaydedilmedi: {decision_data.get('url', '')[:80]}...")
                return False
            
            # pCloud path'i oluştur
            pcloud_path = self.get_pcloud_path(decision_data)
            
            # pCloud'dan indir veya yeni oluştur, bağlantı al
            conn, lock = self.get_db_connection(pcloud_path)
            temp_path = self.get_temp_db_path(pcloud_path)
            
            with lock:  # Thread-safe yazma
                cursor = conn.cursor()
                
                # URL zaten varsa atla
                cursor.execute("SELECT id FROM decisions WHERE url = ?", (check_url,))
                if cursor.fetchone():
                    return True  # Zaten mevcut
                
                # FTS5 oluşturma devre dışı bırakıldı (kullanıcı isteği üzerine)
                fts_available = False
                
                # Veriyi kaydet
                cursor.execute("""
                    INSERT INTO decisions (title, url, content, metadata_json, legislation_json)
                    VALUES (?, ?, ?, ?, ?)
                """, (
                    decision_data.get('title', ''),
                    check_url,
                    content,
                    json.dumps(decision_data.get('metadata', {})),
                    json.dumps(decision_data.get('legislation', []))
                ))
                
                inserted_id = cursor.lastrowid
                
                # Commit yap
                commit_success = False
                try:
                    conn.commit()
                    commit_success = True
                except sqlite3.OperationalError as commit_error:
                    # Commit sırasında trigger hatası olabilir
                    error_msg = str(commit_error).lower()
                    if "vtable constructor failed" in error_msg or "fts5" in error_msg:
                        # FTS5 trigger hatası - trigger'ları sil ve tekrar dene
                        try:
                            cursor.execute("DROP TRIGGER IF EXISTS decisions_ai")
                            cursor.execute("DROP TRIGGER IF EXISTS decisions_au")
                            cursor.execute("DROP TRIGGER IF EXISTS decisions_ad")
                            conn.commit()
                            # Ana tabloya yazıldı mı kontrol et
                            cursor.execute("SELECT id FROM decisions WHERE id = ?", (inserted_id,))
                            if cursor.fetchone():
                                # Ana tabloya yazıldı, başarılı say
                                commit_success = True
                                fts_available = False  # FTS5 devre dışı
                            else:
                                # Ana tabloya yazılmadı, rollback yap
                                conn.rollback()
                                raise
                        except:
                            # Kontrol sırasında hata, rollback yap
                            conn.rollback()
                            raise
                    else:
                        # Diğer commit hataları
                        try:
                            cursor.execute("SELECT id FROM decisions WHERE id = ?", (inserted_id,))
                            if cursor.fetchone():
                                # Ana tabloya yazıldı, başarılı say
                                commit_success = True
                            else:
                                # Ana tabloya yazılmadı, rollback yap
                                conn.rollback()
                                raise
                        except:
                            # Kontrol sırasında hata, rollback yap
                            conn.rollback()
                            raise
                
                # Commit başarılıysa, ana tabloya yazıldığını doğrula
                if commit_success:
                    try:
                        cursor.execute("SELECT id FROM decisions WHERE id = ? AND url = ?", (inserted_id, check_url))
                        if not cursor.fetchone():
                            # Ana tabloya yazılmamış, hata
                            raise Exception("Ana tabloya yazılamadı")
                    except Exception as verify_error:
                        # Doğrulama hatası
                        raise Exception(f"Kayıt doğrulanamadı: {verify_error}")
                
                # FTS5 çalışmıyorsa trigger'ı tekrar oluşturma
                # (FTS5 çalışmıyorsa zaten trigger'lar silindi, tekrar oluşturmaya gerek yok)
                # Sadece FTS5 çalışıyorsa kontrol et
                if fts_available:
                    # FTS5 çalışıyor, trigger'ın başarılı olup olmadığını kontrol et (opsiyonel)
                    try:
                        cursor.execute("SELECT rowid FROM decisions_fts WHERE rowid = ? LIMIT 1", (inserted_id,))
                        fts_result = cursor.fetchone()
                        # Eğer FTS5'e yazılamadıysa, manuel eklemeyi dene (opsiyonel)
                        if not fts_result:
                            try:
                                cursor.execute("""
                                    INSERT INTO decisions_fts(rowid, title, content) 
                                    VALUES (?, ?, ?)
                                """, (inserted_id, decision_data.get('title', ''), content))
                                conn.commit()
                            except:
                                # FTS5 çalışmıyor, ama ana tabloya yazıldı - bu yeterli
                                pass
                    except (sqlite3.OperationalError, sqlite3.DatabaseError) as fts_error:
                        # FTS5 tablosu erişilemiyor, ama ana tabloya yazıldı - bu yeterli
                        pass
                
                # WAL checkpoint yap (dosyanın kilitlenmesini önlemek için)
                try:
                    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")  # TRUNCATE ile WAL dosyasını temizle
                except:
                    pass
                
                # Ana tabloya yazıldığını bir kez daha kontrol et
                try:
                    cursor.execute("SELECT id FROM decisions WHERE id = ? AND url = ?", (inserted_id, check_url))
                    if cursor.fetchone():
                        # Ana tabloya yazıldı - başarılı
                        if not fts_available:
                            # FTS5 başarısız ama ana tabloya kayıt başarılı
                            with self.print_lock:
                                print(f"  ✅ Ana tabloya kaydedildi (FTS5 sonradan oluşturulabilir)")
                        
                        # pCloud'a yükleme listesine ekle (batch yükleme için)
                        if self.pcloud_enabled and pcloud_path:
                            self.dirty_databases.add(pcloud_path)
                        
                        return True  # Başarılı - ana tabloya yazıldı
                    else:
                        raise Exception("Ana tabloya yazıldığı doğrulanamadı")
                except Exception as final_check:
                    raise Exception(f"Final doğrulama hatası: {final_check}")
                
        except sqlite3.IntegrityError:
            return True
        except Exception as e:
            with self.print_lock:
                print(f"  ✗ SQLite kayıt hatası: {e}")
            # "database disk image is malformed" veya FTS5 hatası için özel işlem
            error_msg = str(e).lower()
            is_fts5_error = ("vtable constructor failed" in error_msg or
                            ("fts5" in error_msg and "trigger" in error_msg))
            is_malformed = ("database disk image is malformed" in error_msg or 
                           "malformed" in error_msg)
            
            if is_fts5_error:
                # FTS5 hatası - trigger'ları sil ve tekrar dene (FTS5 olmadan)
                if pcloud_path:
                    try:
                        # Yeni bağlantı al
                        conn, lock = self.get_db_connection(pcloud_path)
                        with lock:
                            cursor = conn.cursor()
                            # Trigger'ları sil
                            cursor.execute("DROP TRIGGER IF EXISTS decisions_ai")
                            cursor.execute("DROP TRIGGER IF EXISTS decisions_au")
                            cursor.execute("DROP TRIGGER IF EXISTS decisions_ad")
                            conn.commit()
                            
                            # URL zaten varsa atla
                            cursor.execute("SELECT id FROM decisions WHERE url = ?", (check_url,))
                            if cursor.fetchone():
                                return True  # Zaten mevcut
                            
                            # Tekrar kaydet (FTS5 olmadan)
                            cursor.execute("""
                                INSERT INTO decisions (title, url, content, metadata_json, legislation_json)
                                VALUES (?, ?, ?, ?, ?)
                            """, (
                                decision_data.get('title', ''),
                                check_url,
                                content if content else decision_data.get('content', ''),
                                json.dumps(decision_data.get('metadata', {})),
                                json.dumps(decision_data.get('legislation', []))
                            ))
                            conn.commit()
                            
                            # Doğrula
                            inserted_id = cursor.lastrowid
                            cursor.execute("SELECT id FROM decisions WHERE url = ?", (check_url,))
                            if cursor.fetchone():
                                with self.print_lock:
                                    print(f"  ✅ FTS5 olmadan kaydedildi (sonradan oluşturulabilir)")
                                
                                # pCloud'a yükleme listesine ekle
                                if self.pcloud_enabled and pcloud_path:
                                    self.dirty_databases.add(pcloud_path)
                                
                                return True
                    except Exception as retry_error:
                        # Tekrar deneme de başarısız, failed listesine ekle
                        pass
                
                # Başarısız, failed listesine ekle
                failed_info = {
                    'url': check_url,
                    'title': decision_data.get('title', ''),
                    'daire': decision_data.get('metadata', {}).get('daire', ''),
                    'esasNo': decision_data.get('metadata', {}).get('esasNo', ''),
                    'kararNo': decision_data.get('metadata', {}).get('kararNo', ''),
                    'kararTarihi': decision_data.get('metadata', {}).get('kararTarihi', ''),
                    'durum': decision_data.get('metadata', {}).get('durum', ''),
                    'decision_data': decision_data  # Tam karar verisi (tekrar denemek için)
                }
                if failed_info not in self.failed_save_decisions:
                    self.failed_save_decisions.append(failed_info)
                    with self.print_lock:
                        print(f"  📝 Veritabanı hatası olan karar listeye eklendi (Toplam: {len(self.failed_save_decisions)})")
                return False
                
            elif is_malformed:
                # Veritabanı bağlantısını cache'den çıkar
                if pcloud_path:
                    if pcloud_path in self.db_connections:
                        try:
                            self.db_connections[pcloud_path].close()
                        except:
                            pass
                        del self.db_connections[pcloud_path]
                        if pcloud_path in self.db_locks:
                            del self.db_locks[pcloud_path]
                    
                    # "database disk image is malformed" hatası için pCloud'dan yeniden indir
                    if is_malformed:
                        try:
                            # Cache'i temizle ve yeniden indir
                            if temp_path and temp_path.exists():
                                try:
                                    temp_path.unlink()  # Bozuk dosyayı sil
                                except:
                                    pass
                            
                            # Yeni bir veritabanı oluştur (pCloud'dan indir veya yeni)
                            try:
                                temp_path = self.pcloud_download_file(pcloud_path)
                                if temp_path is None or not temp_path.exists():
                                    temp_path = self.get_temp_db_path(pcloud_path)
                                    new_conn = sqlite3.connect(str(temp_path), check_same_thread=False)
                                    new_conn.execute("PRAGMA journal_mode=WAL")
                                    new_conn.execute("PRAGMA synchronous=NORMAL")
                                    self._create_tables(new_conn)
                                    new_conn.close()
                                    with self.print_lock:
                                        print(f"  ✅ Yeni veritabanı dosyası oluşturuldu")
                                
                                # Tekrar kaydetmeyi dene (sadece 1 kez)
                                try:
                                    conn, lock = self.get_db_connection(pcloud_path)
                                    with lock:
                                        cursor = conn.cursor()
                                        # URL zaten varsa atla
                                        cursor.execute("SELECT id FROM decisions WHERE url = ?", (check_url,))
                                        if cursor.fetchone():
                                            return True  # Zaten mevcut
                                        
                                        # Veriyi kaydet
                                        cursor.execute("""
                                            INSERT INTO decisions (title, url, content, metadata_json, legislation_json)
                                            VALUES (?, ?, ?, ?, ?)
                                        """, (
                                            decision_data.get('title', ''),
                                            check_url,
                                            content if content else decision_data.get('content', ''),
                                            json.dumps(decision_data.get('metadata', {})),
                                            json.dumps(decision_data.get('legislation', []))
                                        ))
                                        conn.commit()
                                        
                                        # Ana tabloya yazıldığını doğrula
                                        inserted_id = cursor.lastrowid
                                        cursor.execute("SELECT id FROM decisions WHERE id = ? AND url = ?", (inserted_id, check_url))
                                        if cursor.fetchone():
                                            with self.print_lock:
                                                print(f"  ✅ Yeni veritabanına başarıyla kaydedildi")
                                            
                                            # pCloud'a yükleme listesine ekle
                                            if self.pcloud_enabled and pcloud_path:
                                                self.dirty_databases.add(pcloud_path)
                                            
                                            return True
                                except Exception as retry_error:
                                    with self.print_lock:
                                        print(f"  ⚠ Yeni veritabanı oluşturma/tekrar deneme başarısız: {retry_error}")
                            except Exception as create_error:
                                with self.print_lock:
                                    print(f"  ⚠ Yeni veritabanı dosyası oluşturulamadı: {create_error}")
                        except Exception as repair_error:
                            with self.print_lock:
                                print(f"  ⚠ Veritabanı onarım denemesi başarısız: {repair_error}")
                
                # Hatayı listeye ekle (düzeltme denemesi yapmadan)
                failed_info = {
                    'url': check_url,
                    'title': decision_data.get('title', ''),
                    'daire': decision_data.get('metadata', {}).get('daire', ''),
                    'esasNo': decision_data.get('metadata', {}).get('esasNo', ''),
                    'kararNo': decision_data.get('metadata', {}).get('kararNo', ''),
                    'kararTarihi': decision_data.get('metadata', {}).get('kararTarihi', ''),
                    'durum': decision_data.get('metadata', {}).get('durum', ''),
                    'decision_data': decision_data  # Tam karar verisi (tekrar denemek için)
                }
                if failed_info not in self.failed_save_decisions:
                    self.failed_save_decisions.append(failed_info)
                    with self.print_lock:
                        print(f"  📝 Veritabanı hatası olan karar listeye eklendi (Toplam: {len(self.failed_save_decisions)})")
            return False

    def save_to_sqlite_batch(self, decisions_list: List[Dict]) -> int:
        """Kararları SQLite'a toplu kaydet (FTS5 ile)"""
        if not decisions_list:
            return 0
        
        saved_count = 0
        decisions_by_db = {}
        
        for decision_data in decisions_list:
            try:
                pcloud_path = self.get_pcloud_path(decision_data)
                
                if pcloud_path not in decisions_by_db:
                    decisions_by_db[pcloud_path] = []
                decisions_by_db[pcloud_path].append(decision_data)
            except:
                continue
        
        # Her DB için batch insert yap
        for pcloud_path, db_decisions in decisions_by_db.items():
            try:
                conn, lock = self.get_db_connection(pcloud_path)
                temp_path = self.get_temp_db_path(pcloud_path)
                
                with lock:
                    cursor = conn.cursor()
                    batch_data = []
                    
                    for decision_data in db_decisions:
                        check_url = decision_data.get('url', '')
                        base_url = "https://emsal.uyap.gov.tr/"
                        if check_url.startswith(base_url):
                            check_url = check_url[len(base_url):]
                        
                        cursor.execute("SELECT id FROM decisions WHERE url = ?", (check_url,))
                        if cursor.fetchone():
                            continue
                        
                        batch_data.append((
                            decision_data.get('title', ''),
                            check_url,
                            decision_data.get('content', ''),
                            json.dumps(decision_data.get('metadata', {})),
                            json.dumps(decision_data.get('legislation', []))
                        ))
                    
                    if batch_data:
                        cursor.executemany("""
                            INSERT INTO decisions (title, url, content, metadata_json, legislation_json)
                            VALUES (?, ?, ?, ?, ?)
                        """, batch_data)
                        conn.commit()
                        # WAL checkpoint yap (dosyanın kilitlenmesini önlemek için)
                        try:
                            conn.execute("PRAGMA wal_checkpoint(PASSIVE)")
                        except:
                            pass
                        saved_count += len(batch_data)
                        
                        # pCloud'a yükleme listesine ekle (batch yükleme için)
                        if self.pcloud_enabled and pcloud_path:
                            self.dirty_databases.add(pcloud_path)
                        
            except Exception as e:
                with self.print_lock:
                    print(f"  ✗ SQLite batch kayıt hatası ({pcloud_path}): {e}")
                continue
        
        return saved_count
    
    def upload_dirty_databases(self, max_count: Optional[int] = None):
        """Yüklenmeyi bekleyen veritabanlarını pCloud'a yükle"""
        if not self.pcloud_enabled or not self.dirty_databases:
            return
        
        upload_count = 0
        max_upload = max_count or len(self.dirty_databases)
        
        for pcloud_path in list(self.dirty_databases)[:max_upload]:
            try:
                temp_path = self.get_temp_db_path(pcloud_path)
                if not temp_path.exists():
                    # Dosya yok, listeden çıkar
                    self.dirty_databases.discard(pcloud_path)
                    continue
                
                # Veritabanı bağlantısını kapat (yükleme için)
                if pcloud_path in self.db_connections:
                    try:
                        conn = self.db_connections[pcloud_path]
                        # WAL checkpoint yap
                        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
                        conn.commit()
                        conn.close()
                    except:
                        try:
                            self.db_connections[pcloud_path].close()
                        except:
                            pass
                    del self.db_connections[pcloud_path]
                    if pcloud_path in self.db_locks:
                        del self.db_locks[pcloud_path]
                
                # pCloud'a yükle
                with self.pcloud_lock:
                    upload_success = self.pcloud_upload_file(temp_path, pcloud_path)
                    if upload_success:
                        self.dirty_databases.discard(pcloud_path)
                        upload_count += 1
                        # Dosya cache'ini güncelle (yükleme zamanını kaydet)
                        if pcloud_path in self.db_file_cache:
                            self.db_file_cache[pcloud_path] = (temp_path, time.time())
                        # Mesaj sadece toplu yükleme sonunda gösterilecek
                    else:
                        with self.print_lock:
                            print(f"  ⚠ pCloud'a yüklenemedi: {pcloud_path.split('/')[-2]}/{pcloud_path.split('/')[-1]}")
                
            except Exception as e:
                with self.print_lock:
                    print(f"  ⚠ Yükleme hatası ({pcloud_path}): {e}")
                continue
        
        if upload_count > 0:
            with self.print_lock:
                # Sadece toplu yükleme mesajı göster (her dosya için ayrı mesaj yok)
                print(f"  💾 {upload_count} veritabanı pCloud'a yüklendi (Kalan: {len(self.dirty_databases)} yükleme bekliyor)")
    
    def background_uploader(self):
        """Arka planda periyodik olarak veritabanlarını yükle"""
        while self.upload_thread_running:
            try:
                time.sleep(self.upload_interval)
                
                # Batch size'a ulaşıldıysa veya belirli süre geçtiyse yükle
                if len(self.dirty_databases) >= self.upload_batch_size:
                    self.upload_dirty_databases(max_count=self.upload_batch_size)
                    self.last_upload_time = time.time()
                elif len(self.dirty_databases) > 0 and time.time() - self.last_upload_time > self.upload_interval:
                    self.upload_dirty_databases(max_count=5)  # Her 30 saniyede 5 tane yükle
                    self.last_upload_time = time.time()
            except Exception as e:
                with self.print_lock:
                    print(f"  ⚠ Arka plan yükleme hatası: {e}")
    
    def cleanup(self, close_browser: bool = False):
        """Temizlik işlemleri"""
        # Yükleme thread'ini durdur
        self.upload_thread_running = False
        
        # Kalan dirty_databases'i yükle
        if self.dirty_databases:
            with self.print_lock:
                print(f"  💾 Kalan {len(self.dirty_databases)} veritabanı yükleniyor...")
            self.upload_dirty_databases()
        
        # DB bağlantılarını kapat ve WAL checkpoint yap
        for db_path_str, conn in self.db_connections.items():
            try:
                # WAL checkpoint yap (WAL dosyasını ana DB'ye birleştir)
                conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
                conn.commit()
                conn.close()
            except Exception as e:
                try:
                    conn.close()
                except:
                    pass
        
        self.db_connections.clear()
        self.db_locks.clear()
        
        # Tüm açık bağlantıları zorla kapat
        import gc
        gc.collect()
    
    # ========== Arama Fonksiyonu (FTS5 ile) ==========
    
    def search_in_db(self, search_term: str, limit: Optional[int] = None, offset: int = 0, court_type: Optional[str] = None, court_name: Optional[str] = None) -> Tuple[List[Dict], int]:
        """
        pCloud'daki veritabanlarında FTS5 ile arama yap
        Returns: (results, total_count)
        """
        results = []
        # pCloud'dan tüm veritabanı path'lerini al
        db_paths = self.pcloud_list_databases()
        
        if court_type:
            db_paths = [p for p in db_paths if f"/{court_type}/" in p]
        if court_name:
            db_paths = [p for p in db_paths if f"/{court_name}/" in p]
        
        # Önce toplam sayıyı bul
        total_count = 0
        for pcloud_path in db_paths:
            try:
                conn, lock = self.get_db_connection(pcloud_path)
                with lock:
                    cursor = conn.cursor()
                    try:
                        cursor.execute("""
                            SELECT COUNT(*) 
                            FROM decisions d
                            JOIN decisions_fts fts ON d.id = fts.rowid
                            WHERE decisions_fts MATCH ?
                        """, (search_term,))
                        count = cursor.fetchone()[0]
                        total_count += count
                    except:
                        # FTS5 yok, LIKE ile say
                        cursor.execute("""
                            SELECT COUNT(*) 
                            FROM decisions
                            WHERE title LIKE ? OR content LIKE ?
                        """, (f"%{search_term}%", f"%{search_term}%"))
                        count = cursor.fetchone()[0]
                        total_count += count
            except Exception as e:
                pass
        
        # Sonuçları al (limit yok - tüm sonuçları al)
        for pcloud_path in db_paths:
            try:
                conn, lock = self.get_db_connection(pcloud_path)
                with lock:
                    conn.row_factory = sqlite3.Row
                    cursor = conn.cursor()
                    
                    try:
                        # FTS5 ile arama
                        cursor.execute("""
                            SELECT 
                                d.id,
                                d.title,
                                d.url,
                                d.content,
                                d.metadata_json,
                                snippet(decisions_fts, 2, '<mark>', '</mark>', '...', 64) as snippet,
                                bm25(decisions_fts) as rank
                            FROM decisions d
                            JOIN decisions_fts fts ON d.id = fts.rowid
                            WHERE decisions_fts MATCH ?
                            ORDER BY bm25(decisions_fts)
                        """, (search_term,))
                    except:
                        # FTS5 yok, LIKE ile arama
                        cursor.execute("""
                            SELECT 
                                id,
                                title,
                                url,
                                content,
                                metadata_json,
                                '' as snippet,
                                0 as rank
                            FROM decisions
                            WHERE title LIKE ? OR content LIKE ?
                            ORDER BY created_at DESC
                        """, (f"%{search_term}%", f"%{search_term}%"))
                    
                    for row in cursor.fetchall():
                        results.append({
                            'id': row['id'],
                            'title': row['title'],
                            'url': row['url'],
                            'content': row['content'],
                            'metadata': json.loads(row['metadata_json']) if row['metadata_json'] else {},
                            'snippet': row.get('snippet', ''),
                            'rank': row.get('rank', 0),
                            'db_source': pcloud_path.split('/')[-2]  # Daire adı
                        })
            except Exception as e:
                print(f"Arama hatası ({pcloud_path}): {e}")
        
        # Rank'e göre sırala
        results.sort(key=lambda x: x.get('rank', 0))
        
        # Sayfalama uygula
        if limit is not None:
            end_index = offset + limit
            return (results[offset:end_index], total_count)
        else:
            return (results[offset:], total_count)


def main():
    import sys
    
    try:
        print("\n" + "=" * 50)
        print("EMSAL UYAP İstinaf Karar Arama ve Görüntüleme - SQLite + FTS5")
        print("=" * 50)
        print("🚀 Script başlatılıyor...\n")
        
        print("   🔄 Scraper oluşturuluyor...")
        scraper = IstinafScraperSQLite()
        print("   ✓ Scraper oluşturuldu\n")
        
        # Cookie gerekmez - JSESSIONID otomatik yönetilir
        print("✓ Session hazır (JSESSIONID otomatik yönetilecek)\n")
        
        # Döngü - birden fazla arama yapabilmek için
        try:
            while True:
                print("\n" + "=" * 50)
                print("🔍 Yeni arama yapmak için kelime girin")
                print("   (Çıkmak için 'çık' veya 'exit' yazın)")
                print("   (Veritabanında arama için 'db:kelime' yazın)")
                print("-" * 50)
                
                query = input("\n🔍 Arama kelimesi: ").strip()
                
                if not query or query.lower() in ['çık', 'exit', 'quit']:
                    break
                
                # Veritabanında arama
                if query.startswith('db:'):
                    search_term = query[3:].strip()
                    print(f"\n🔍 Veritabanında arama: '{search_term}'...")
                    results, total_count = scraper.search_in_db(search_term, limit=None)
                    print(f"\n📊 Toplam {total_count} sonuç bulundu (Gösterilen: {len(results)})")
                    for i, r in enumerate(results[:20], 1):
                        print(f"\n{i}. {r['title']}")
                        print(f"   URL: {r['url']}")
                        if r.get('snippet'):
                            print(f"   Snippet: {r['snippet'][:150]}...")
                    if len(results) > 20:
                        print(f"\n... ve {len(results) - 20} sonuç daha (Toplam: {total_count})")
                    continue
                
                # Arama yap
                print(f"\n🔍 Arama başlatılıyor: '{query}'...")
                counters = scraper.search(query)
                
                if not counters:
                    print("✗ Arama başarısız!")
                    continue
                
                total_count = counters.get('total', 0)
                print(f"📊 Toplam sonuç: {total_count:,}")
                
                # Checkpoint dosyası - pCloud'dan yükle
                checkpoint_name = f"checkpoint_{query}.json"
                temp_checkpoint = Path(scraper.temp_dir) / "istinaf_checkpoints" / checkpoint_name
                checkpoint_file_found = None
                
                # pCloud'dan checkpoint'i indir
                if scraper.pcloud_enabled:
                    try:
                        downloaded = scraper.pcloud_download_checkpoint(checkpoint_name)
                        if downloaded and downloaded.exists():
                            checkpoint_file_found = str(downloaded)
                            print(f"📌 Checkpoint pCloud'dan yüklendi: {checkpoint_name}")
                    except Exception as e:
                        print(f"  ⚠ Checkpoint pCloud'dan yüklenemedi: {e}")
                
                # Eğer pCloud'dan yüklenemediyse, geçici dizinde ara
                if not checkpoint_file_found and temp_checkpoint.exists():
                    checkpoint_file_found = str(temp_checkpoint)
                    print(f"📌 Checkpoint geçici dizinde bulundu: {checkpoint_file_found}")
                
                # Checkpoint dosyası path'i (kaydetme için - geçici dizin)
                checkpoint_file = str(temp_checkpoint)
                
                # Checkpoint'i yükle
                start_page = 1
                total_saved = [0]  # Liste olarak tanımla (wait_with_save için)
                total_processed = 0
                # Checkpoint yoksa listeleri başlat
                if not checkpoint_file_found:
                    print(f"📌 Checkpoint dosyası bulunamadı, yeni başlangıç yapılıyor...")
                    scraper.skipped_decisions = []
                    scraper.skipped_pages = []
                    scraper.failed_save_decisions = []
                    scraper.corrupted_db_files = []
                
                if checkpoint_file_found:
                    print(f"📌 Checkpoint dosyası bulundu, yükleniyor: {checkpoint_file_found}")
                    checkpoint_loaded = False
                    try:
                        with open(checkpoint_file_found, 'r', encoding='utf-8') as f:
                            checkpoint = json.load(f)
                            checkpoint_loaded = True
                    except json.JSONDecodeError as e:
                        # JSON parse hatası - dosya bozuk olabilir, kurtarmayı dene
                        print(f"  ⚠ Checkpoint JSON parse hatası: {e}")
                        print(f"  🔧 Kurtarma deneniyor...")
                        
                        # Yedek al
                        import shutil
                        backup_file = checkpoint_file_found + '.corrupted'
                        try:
                            shutil.copy2(checkpoint_file_found, backup_file)
                            print(f"  💾 Bozuk checkpoint yedeklendi: {backup_file}")
                        except:
                            pass
                        
                        # Dosyayı satır satır oku ve geçerli JSON kısmını bul
                        try:
                            with open(checkpoint_file_found, 'r', encoding='utf-8') as f:
                                content = f.read()
                                # Son geçerli JSON objesini bulmaya çalış
                                # Önce tamamlanmamış son satırı kaldır
                                lines = content.split('\n')
                                for i in range(len(lines), 0, -1):
                                    try:
                                        partial_content = '\n'.join(lines[:i])
                                        # Eğer son satır tamamlanmamışsa, bir önceki satıra kadar dene
                                        if not partial_content.strip().endswith('}'):
                                            # Son satırı kaldır ve tekrar dene
                                            if i > 1:
                                                partial_content = '\n'.join(lines[:i-1])
                                                if partial_content.strip().endswith('}'):
                                                    checkpoint = json.loads(partial_content)
                                                    checkpoint_loaded = True
                                                    print(f"  ✅ Checkpoint kurtarıldı (son {i-1} satır kullanıldı)")
                                                    break
                                        else:
                                            checkpoint = json.loads(partial_content)
                                            checkpoint_loaded = True
                                            print(f"  ✅ Checkpoint kurtarıldı (son {i} satır kullanıldı)")
                                            break
                                    except json.JSONDecodeError:
                                        continue
                        except Exception as e2:
                            print(f"  ✗ Kurtarma başarısız: {e2}")
                    except Exception as e:
                        print(f"  ⚠ Checkpoint yüklenirken hata: {e}")
                        import traceback
                        traceback.print_exc()
                    
                    if checkpoint_loaded:
                        try:
                            start_page = checkpoint.get('last_page', 1) + 1
                            total_saved = [checkpoint.get('total_saved', 0)]  # Liste olarak tanımla
                            total_processed = checkpoint.get('total_processed', 0)
                            # Atlanan kararları yükle (kontrol yapmadan - indirme döngüsünde kontrol edilecek)
                            scraper.skipped_decisions = checkpoint.get('skipped_decisions', [])
                            if not isinstance(scraper.skipped_decisions, list):
                                scraper.skipped_decisions = []
                            # Geçersiz elemanları temizle
                            scraper.skipped_decisions = [
                                item for item in scraper.skipped_decisions
                                if isinstance(item, dict) and 'url' in item
                            ]
                            original_count = len(scraper.skipped_decisions)
                            removed_count = 0  # Kontrol indirme döngüsünde yapılacak
                            
                            # Atlanan sayfaları yükle
                            scraper.skipped_pages = checkpoint.get('skipped_pages', [])
                            if not isinstance(scraper.skipped_pages, list):
                                scraper.skipped_pages = []
                            # Geçersiz elemanları temizle
                            scraper.skipped_pages = [
                                item for item in scraper.skipped_pages
                                if isinstance(item, (int, str)) and (isinstance(item, int) or str(item).isdigit())
                            ]
                            
                            # Veritabanı kayıt hatası olan kararları yükle (kontrol yapmadan - indirme döngüsünde kontrol edilecek)
                            scraper.failed_save_decisions = checkpoint.get('failed_save_decisions', [])
                            if not isinstance(scraper.failed_save_decisions, list):
                                scraper.failed_save_decisions = []
                            # Geçersiz elemanları temizle
                            scraper.failed_save_decisions = [
                                item for item in scraper.failed_save_decisions
                                if isinstance(item, dict) and 'url' in item
                            ]
                            original_failed_count = len(scraper.failed_save_decisions)
                            removed_failed_count = 0  # Kontrol indirme döngüsünde yapılacak
                            
                            # Bozuk veritabanı dosyalarını yükle
                            scraper.corrupted_db_files = checkpoint.get('corrupted_db_files', [])
                            if not isinstance(scraper.corrupted_db_files, list):
                                scraper.corrupted_db_files = []
                            # Geçersiz elemanları temizle
                            scraper.corrupted_db_files = [
                                item for item in scraper.corrupted_db_files
                                if isinstance(item, dict) and 'file' in item
                            ]
                            
                            print(f"\n📌 Checkpoint bulundu: Sayfa {start_page}'den devam ediliyor")
                            print(f"   - Önceki işlem: {total_processed} karar işlendi, {total_saved[0]} karar kaydedildi")
                            if original_count > 0:
                                print(f"   - Atlanan kararlar: {len(scraper.skipped_decisions)} (zaten indirilen {removed_count} karar listeden çıkarıldı)")
                            if len(scraper.skipped_pages) > 0:
                                print(f"   - Atlanan sayfalar: {len(scraper.skipped_pages)} sayfa (daha sonra tekrar denenmek üzere kaydedildi)")
                            if original_failed_count > 0:
                                print(f"   - Veritabanı hatası olan kararlar: {len(scraper.failed_save_decisions)} (zaten kaydedilen {removed_failed_count} karar listeden çıkarıldı)")
                        except Exception as e:
                            print(f"  ⚠ Checkpoint verileri işlenirken hata: {e}, baştan başlanıyor")
                            start_page = 1
                            scraper.skipped_decisions = []
                            scraper.skipped_pages = []
                            scraper.failed_save_decisions = []
                    else:
                        # Checkpoint yüklenemedi, baştan başla
                        print(f"  ⚠ Checkpoint yüklenemedi, baştan başlanıyor")
                        start_page = 1
                        scraper.skipped_decisions = []
                        scraper.skipped_pages = []
                        scraper.failed_save_decisions = []
                else:
                    # Checkpoint yoksa bilgi ver
                    print(f"\n📌 Checkpoint dosyası bulunamadı, yeni başlangıç yapılıyor...")
                
                # Failed save decisions'ı önce dene (script her açılışında)
                if len(scraper.failed_save_decisions) > 0:
                    print(f"\n🔄 Veritabanı hatası olan kararlar deneniyor ({len(scraper.failed_save_decisions)} karar)...")
                    retry_failed_success = []
                    retry_failed_failed = []
                    
                    for failed in scraper.failed_save_decisions[:]:  # Kopya al
                        # Karar verisi varsa direkt kaydet (UYAP'a bağlanmadan)
                        decision_data = failed.get('decision_data')
                        if decision_data:
                            # Zaten varsa listeden çıkar (decision_data ile kontrol et)
                            if scraper.check_url_in_db(failed['url'], decision_data):
                                scraper.failed_save_decisions.remove(failed)
                                retry_failed_success.append(failed['url'])
                                continue
                            print(f"  🔄 Tekrar deneniyor: {failed.get('title', failed['url'])[:60]}...")
                            try:
                                if scraper.save_to_sqlite(decision_data, failed['url']):
                                    scraper.failed_save_decisions.remove(failed)
                                    retry_failed_success.append(failed['url'])
                                    total_saved[0] += 1
                                    print(f"  ✓ Başarıyla kaydedildi (Kalan: {len(scraper.failed_save_decisions)})")
                                else:
                                    retry_failed_failed.append(failed['url'])
                            except Exception as e:
                                print(f"  ✗ Hala kaydedilemedi: {e}")
                                retry_failed_failed.append(failed['url'])
                        else:
                            # decision_data yoksa atla (UYAP'a bağlanmak gerekir)
                            retry_failed_failed.append(failed['url'])
                    
                    if len(retry_failed_success) > 0:
                        print(f"  ✅ {len(retry_failed_success)} karar başarıyla kaydedildi")
                    if len(retry_failed_failed) > 0:
                        print(f"  ⚠ {len(retry_failed_failed)} karar hala kaydedilemedi (listede kaldı)")
                    
                    # Checkpoint'i güncelle (failed_save_decisions listesi güncellendi)
                    checkpoint_data = {
                        'last_page': start_page - 1 if start_page > 1 else 1,
                        'total_saved': total_saved[0],
                        'total_processed': total_processed,
                        'query': query,
                        'skipped_decisions': scraper.skipped_decisions,
                        'skipped_pages': scraper.skipped_pages,
                        'failed_save_decisions': scraper.failed_save_decisions,
                        'corrupted_db_files': scraper.corrupted_db_files
                    }
                    with open(checkpoint_file, 'w', encoding='utf-8') as f:
                        json.dump(checkpoint_data, f, ensure_ascii=False, indent=2)
                
                if len(scraper.skipped_decisions) > 0:
                    print(f"📝 Atlanan {len(scraper.skipped_decisions)} karar var (captcha bekleme süresinde deneniyor)")
                
                # Atlanan sayfaları tekrar dene (script her açılışında)
                if len(scraper.skipped_pages) > 0:
                    print(f"\n🔄 Atlanan sayfalar deneniyor ({len(scraper.skipped_pages)} sayfa)...")
                    retry_pages_success = []
                    retry_pages_failed = []
                    
                    for skipped_page in scraper.skipped_pages[:]:  # Kopya al (liste değişecek)
                        print(f"  🔄 Tekrar deneniyor: Sayfa {skipped_page}...")
                        json_response = scraper.get_search_results(query, page=skipped_page, page_size=10)
                        
                        if not json_response:
                            print(f"  ⚠ Sayfa {skipped_page} hala boş (captcha olabilir)")
                            print(f"  ⏸️  10 saniye bekleniyor (bekleyen kararlar kaydediliyor), sonra tekrar denenecek...")
                            scraper.wait_with_save(10, total_saved=total_saved)
                            
                            # Session'ı yeniden başlat
                            scraper.reset_session()
                            
                            print(f"  🔄 Sayfa {skipped_page} tekrar deneniyor...")
                            json_response = scraper.get_search_results(query, page=skipped_page, page_size=10)
                            
                            if not json_response:
                                print(f"  ⚠ Sayfa {skipped_page} hala boş")
                                retry_pages_failed.append(skipped_page)
                                continue
                        
                        # Parse et
                        page_results, records_total, records_filtered = scraper.parse_results(json_response)
                        
                        if not page_results:
                            print(f"  ⚠ Sayfa {skipped_page} hala sonuç içermiyor (captcha olabilir)")
                            print(f"  ⏸️  10 saniye bekleniyor (bekleyen kararlar kaydediliyor), sonra tekrar denenecek...")
                            scraper.wait_with_save(10, total_saved=total_saved)
                            
                            # Session'ı yeniden başlat
                            scraper.reset_session()
                            
                            print(f"  🔄 Sayfa {skipped_page} tekrar deneniyor...")
                            json_response = scraper.get_search_results(query, page=skipped_page, page_size=10)
                            
                            if json_response:
                                page_results, records_total, records_filtered = scraper.parse_results(json_response)
                                if not page_results:
                                    print(f"  ⚠ Sayfa {skipped_page} hala sonuç içermiyor")
                                    retry_pages_failed.append(skipped_page)
                                    continue
                            else:
                                print(f"  ⚠ Sayfa {skipped_page} hala boş")
                                retry_pages_failed.append(skipped_page)
                                continue
                        
                        # Sayfa başarılı! Kararları işle
                        print(f"  ✓ Sayfa {skipped_page}: {len(page_results)} sonuç bulundu")
                        retry_pages_success.append(skipped_page)
                        scraper.skipped_pages.remove(skipped_page)  # Listeden çıkar
                        
                        # Kararları indir
                        for result in page_results:
                            # Önce kontrol et (result_dict ile - daire bilgisinden path oluşturulur)
                            if scraper.check_url_in_db(result['url'], result_dict=result):
                                print(f"  ⏭️  Zaten mevcut: {result['title'][:50]}...")
                                total_processed += 1
                                continue
                            
                            print(f"  📥 İndiriliyor: {result['title'][:50]}...")
                            decision_detail = scraper.get_decision_detail(result['url'])
                            
                            # Captcha hatası kontrolü
                            if decision_detail and isinstance(decision_detail, dict) and decision_detail.get('skipped'):
                                skipped_info = {
                                    'url': result['url'],
                                    'title': result.get('title', ''),
                                    'daire': result.get('daire', ''),
                                    'esasNo': result.get('esasNo', ''),
                                    'kararNo': result.get('kararNo', ''),
                                    'kararTarihi': result.get('kararTarihi', ''),
                                    'durum': result.get('durum', ''),
                                    'karar_id': decision_detail.get('karar_id', '')
                                }
                                scraper.skipped_decisions.append(skipped_info)
                                print(f"  📝 Atlanan karar listeye eklendi (Toplam: {len(scraper.skipped_decisions)})")
                                decision_detail = None
                            
                            if decision_detail and not (isinstance(decision_detail, dict) and decision_detail.get('skipped')):
                                decision_detail['metadata'].update({
                                    'daire': result.get('daire', ''),
                                    'esasNo': result.get('esasNo', ''),
                                    'kararNo': result.get('kararNo', ''),
                                    'kararTarihi': result.get('kararTarihi', ''),
                                    'durum': result.get('durum', '')
                                })
                                
                                if scraper.save_to_sqlite(decision_detail, result['url']):
                                    total_saved[0] += 1
                                    print(f"  ✓ Kaydedildi")
                                else:
                                    print(f"  ✗ Kaydedilemedi")
                            else:
                                if not (decision_detail and isinstance(decision_detail, dict) and decision_detail.get('skipped')):
                                    print(f"  ✗ İndirilemedi")
                            
                            total_processed += 1
                    
                    if len(retry_pages_success) > 0:
                        print(f"  ✓ {len(retry_pages_success)} sayfa başarıyla işlendi ve listeden çıkarıldı")
                    if len(retry_pages_failed) > 0:
                        print(f"  ⚠ {len(retry_pages_failed)} sayfa hala boş (listede kaldı)")
                    
                    # Checkpoint'i güncelle
                    checkpoint_data = {
                        'last_page': start_page - 1 if start_page > 1 else 1,
                        'total_saved': total_saved[0],
                        'total_processed': total_processed,
                        'query': query,
                        'skipped_decisions': scraper.skipped_decisions,
                        'skipped_pages': scraper.skipped_pages,
                        'failed_save_decisions': scraper.failed_save_decisions,
                        'corrupted_db_files': scraper.corrupted_db_files
                    }
                    # Klasörün var olduğundan emin ol
                    checkpoint_dir = os.path.dirname(checkpoint_file)
                    if checkpoint_dir:
                        os.makedirs(checkpoint_dir, exist_ok=True)
                    with open(checkpoint_file, 'w', encoding='utf-8') as f:
                        json.dump(checkpoint_data, f, ensure_ascii=False, indent=2)
                
                # Sonuçları al ve indir
                print(f"\n📥 Sonuçlar alınıyor... (Sayfa {start_page}'den başlanıyor)")
                page = start_page
                page_size = 10
                max_results = None  # Limit yok
                empty_page_count = 0  # Üst üste boş sayfa sayacı
                
                while max_results is None or total_processed < max_results:
                    # Sonuçları al
                    json_response = scraper.get_search_results(query, page=page, page_size=page_size)
                    
                    if not json_response:
                        print(f"  ⚠ Sayfa {page} alınamadı veya boş döndü (captcha olabilir)")
                        print(f"  ⏸️  10 saniye bekleniyor (bekleyen kararlar kaydediliyor), sonra tekrar denenecek...")
                        scraper.wait_with_save(10, total_saved=total_saved)
                        
                        # Session'ı yeniden başlat
                        scraper.reset_session()
                        
                        print(f"  🔄 Sayfa {page} tekrar deneniyor...")
                        # Aynı sayfayı tekrar dene, bir sonraki sayfaya geçme
                        continue
                    
                    # Parse et
                    page_results, records_total, records_filtered = scraper.parse_results(json_response)
                    
                    if not page_results:
                        print(f"  ⚠ Sayfa {page}'de sonuç yok (captcha olabilir)")
                        print(f"  ⏸️  10 saniye bekleniyor (bekleyen kararlar kaydediliyor), sonra tekrar denenecek...")
                        scraper.wait_with_save(10, total_saved=total_saved)
                        
                        # Session'ı yeniden başlat
                        scraper.reset_session()
                        
                        print(f"  🔄 Sayfa {page} tekrar deneniyor...")
                        # Aynı sayfayı tekrar dene, bir sonraki sayfaya geçme
                        continue
                    
                    # Sonuç varsa sayacı sıfırla
                    empty_page_count = 0
                    
                    print(f"  ✓ Sayfa {page}: {len(page_results)} sonuç bulundu")
                    
                    # Kararları indir
                    for result in page_results:
                        if max_results and total_processed >= max_results:
                            break
                        
                        # Önce kontrol et (result_dict ile - daire bilgisinden path oluşturulur)
                        if scraper.check_url_in_db(result['url'], result_dict=result):
                            print(f"  ⏭️  Zaten mevcut: {result['title'][:50]}...")
                            total_processed += 1
                            continue
                        
                        # Karar detayını al
                        print(f"  📥 İndiriliyor: {result['title'][:50]}...")
                        decision_detail = scraper.get_decision_detail(result['url'])
                        
                        # None döndüyse (captcha veya hata) 10 saniye bekleyip tekrar dene
                        if not decision_detail:
                            print(f"  ⚠ Karar alınamadı (captcha olabilir)")
                            print(f"  ⏸️  10 saniye bekleniyor (bekleyen kararlar kaydediliyor), sonra tekrar denenecek...")
                            scraper.wait_with_save(10, total_saved=total_saved)
                            
                            # Session'ı yeniden başlat
                            scraper.reset_session()
                            
                            print(f"  🔄 Karar tekrar deneniyor...")
                            decision_detail = scraper.get_decision_detail(result['url'])
                            
                            # Hala None döndüyse bir sonraki karara geç
                            if not decision_detail:
                                print(f"  ⚠ Karar hala alınamadı, bir sonraki karara geçiliyor...")
                                total_processed += 1
                                continue
                        
                        # Captcha hatası kontrolü - atlanan karar mı?
                        if decision_detail and isinstance(decision_detail, dict) and decision_detail.get('skipped'):
                            # Captcha sebebiyle atlanan karar - listeye ekle
                            skipped_info = {
                                'url': result['url'],
                                'title': result.get('title', ''),
                                'daire': result.get('daire', ''),
                                'esasNo': result.get('esasNo', ''),
                                'kararNo': result.get('kararNo', ''),
                                'kararTarihi': result.get('kararTarihi', ''),
                                'durum': result.get('durum', ''),
                                'karar_id': decision_detail.get('karar_id', '')
                            }
                            scraper.skipped_decisions.append(skipped_info)
                            print(f"  📝 Atlanan karar listeye eklendi (Toplam: {len(scraper.skipped_decisions)})")
                            decision_detail = None  # Normal akış için None yap
                        
                        if decision_detail and not (isinstance(decision_detail, dict) and decision_detail.get('skipped')):
                            # Metadata'yı güncelle
                            decision_detail['metadata'].update({
                                'daire': result.get('daire', ''),
                                'esasNo': result.get('esasNo', ''),
                                'kararNo': result.get('kararNo', ''),
                                'kararTarihi': result.get('kararTarihi', ''),
                                'durum': result.get('durum', '')
                            })
                            
                            # Queue'ya ekle (sadece captcha bekleme süresinde kaydedilecek - max 60)
                            scraper.pending_saves.append((decision_detail, result['url']))
                            
                            # Queue 60 elemana ulaştıysa kaydet (bellek kontrolü)
                            if len(scraper.pending_saves) >= 60:
                                saved_in_batch = 0
                                while scraper.pending_saves:
                                    decision_data, url = scraper.pending_saves.pop(0)
                                    if scraper.save_to_sqlite(decision_data, url):
                                        saved_in_batch += 1
                                        total_saved[0] += 1
                                if saved_in_batch > 0:
                                    print(f"  💾 {saved_in_batch} karar toplu kaydedildi (queue limiti: 60)")
                            else:
                                print(f"  ✓ İndirildi (queue'da: {len(scraper.pending_saves)})")
                        else:
                            if not (decision_detail and isinstance(decision_detail, dict) and decision_detail.get('skipped')):
                                print(f"  ✗ İndirilemedi")
                        
                        total_processed += 1
                    
                    # Checkpoint kaydet (queue'daki kararlar captcha bekleme sırasında kaydedilecek)
                    checkpoint_data = {
                        'last_page': page,
                        'total_saved': total_saved[0],
                        'total_processed': total_processed,
                        'query': query,
                        'skipped_decisions': scraper.skipped_decisions,  # Atlanan kararları da kaydet
                        'skipped_pages': scraper.skipped_pages,  # Atlanan sayfaları da kaydet
                        'failed_save_decisions': scraper.failed_save_decisions,  # Veritabanı hatası olan kararları da kaydet
                        'corrupted_db_files': scraper.corrupted_db_files  # Bozuk veritabanı dosyalarını da kaydet
                    }
                    # Checkpoint kaydet (bekleme yok, direkt kaydet)
                    checkpoint_saved = False
                    try:
                        # Checkpoint dosyasını geçici dizine yaz ve pCloud'a yükle
                        checkpoint_name = f"checkpoint_{query}.json"
                        temp_checkpoint = Path(scraper.temp_dir) / "istinaf_checkpoints" / checkpoint_name
                        temp_checkpoint.parent.mkdir(parents=True, exist_ok=True)
                        
                        # Geçici dizine yaz
                        with open(temp_checkpoint, 'w', encoding='utf-8') as f:
                            json.dump(checkpoint_data, f, ensure_ascii=False, indent=2)
                        checkpoint_saved = True
                        
                        # pCloud'a yükle
                        if scraper.pcloud_enabled:
                            pcloud_checkpoint_path = f"{scraper.pcloud_checkpoint_path}/{checkpoint_name}"
                            with scraper.pcloud_lock:
                                if scraper.pcloud_upload_file(temp_checkpoint, pcloud_checkpoint_path):
                                    print(f"  ✅ Checkpoint pCloud'a yüklendi: {checkpoint_name}")
                    except Exception as checkpoint_error:
                        print(f"  ⚠ Checkpoint kayıt hatası: {checkpoint_error}")
                    
                    # Son sayfa kontrolü
                    if len(page_results) < page_size:
                        break
                    
                    page += 1
                
                # Final checkpoint kaydet (queue'daki kararlar captcha bekleme sırasında kaydedilecek)
                checkpoint_data = {
                    'last_page': page,
                    'total_saved': total_saved,
                    'total_processed': total_processed,
                    'query': query,
                    'skipped_decisions': scraper.skipped_decisions,
                    'skipped_pages': scraper.skipped_pages,
                    'failed_save_decisions': scraper.failed_save_decisions,
                    'corrupted_db_files': scraper.corrupted_db_files
                }
                # Final checkpoint kaydet (bekleme yok, direkt kaydet) - pCloud'a
                try:
                    # Checkpoint dosyasını geçici dizine yaz ve pCloud'a yükle
                    checkpoint_name = f"checkpoint_{query}.json"
                    temp_checkpoint = Path(scraper.temp_dir) / "istinaf_checkpoints" / checkpoint_name
                    temp_checkpoint.parent.mkdir(parents=True, exist_ok=True)
                    
                    # Geçici dizine yaz
                    with open(temp_checkpoint, 'w', encoding='utf-8') as f:
                        json.dump(checkpoint_data, f, ensure_ascii=False, indent=2)
                    
                    # pCloud'a yükle
                    if scraper.pcloud_enabled:
                        pcloud_checkpoint_path = f"{scraper.pcloud_checkpoint_path}/{checkpoint_name}"
                        with scraper.pcloud_lock:
                            if scraper.pcloud_upload_file(temp_checkpoint, pcloud_checkpoint_path):
                                print(f"  ✅ Final checkpoint pCloud'a yüklendi: {checkpoint_name}")
                except Exception as checkpoint_error:
                    print(f"  ⚠ Final checkpoint kayıt hatası: {checkpoint_error}")
                
                print(f"\n✅ İşlem tamamlandı!")
                print(f"   - Toplam işlenen: {total_processed}")
                print(f"   - Toplam kaydedilen: {total_saved}")
                print(f"   - Captcha hatası: {scraper.captcha_count}")
                if len(scraper.skipped_decisions) > 0:
                    print(f"   - Atlanan kararlar (manuel indirme için): {len(scraper.skipped_decisions)}")
                if len(scraper.skipped_pages) > 0:
                    print(f"   - Atlanan sayfalar (daha sonra tekrar denenmek üzere): {len(scraper.skipped_pages)} sayfa")
                    print(f"     Sayfa numaraları: {sorted(scraper.skipped_pages)}")
                if len(scraper.skipped_decisions) > 0 or len(scraper.skipped_pages) > 0:
                    checkpoint_name = f"checkpoint_{query}.json"
                    print(f"   - Checkpoint dosyası pCloud'da: {scraper.pcloud_checkpoint_path}/{checkpoint_name}")
                
        except KeyboardInterrupt:
            print("\n\n⚠ Script kullanıcı tarafından durduruldu!")
            # Queue'daki kalan kararları kaydet
            if len(scraper.pending_saves) > 0:
                print(f"\n💾 Queue'daki kalan {len(scraper.pending_saves)} karar kaydediliyor...")
                saved_count = 0
                while scraper.pending_saves:
                    decision_data, url = scraper.pending_saves.pop(0)
                    if scraper.save_to_sqlite(decision_data, url):
                        saved_count += 1
                print(f"  ✓ {saved_count} karar kaydedildi")
            # Checkpoint kaydet (KeyboardInterrupt durumunda) - pCloud'a
            try:
                if 'query' in locals():
                    checkpoint_data = {
                        'last_page': page if 'page' in locals() else 1,
                        'total_saved': total_saved[0] if 'total_saved' in locals() and isinstance(total_saved, list) else (total_saved if 'total_saved' in locals() else 0),
                        'total_processed': total_processed if 'total_processed' in locals() else 0,
                        'query': query,
                        'skipped_decisions': scraper.skipped_decisions,
                        'skipped_pages': scraper.skipped_pages,
                        'failed_save_decisions': scraper.failed_save_decisions,
                        'corrupted_db_files': scraper.corrupted_db_files
                    }
                    checkpoint_name = f"checkpoint_{query}.json"
                    temp_checkpoint = Path(scraper.temp_dir) / "istinaf_checkpoints" / checkpoint_name
                    temp_checkpoint.parent.mkdir(parents=True, exist_ok=True)
                    with open(temp_checkpoint, 'w', encoding='utf-8') as f:
                        json.dump(checkpoint_data, f, ensure_ascii=False, indent=2)
                    
                    # pCloud'a yükle
                    if scraper.pcloud_enabled:
                        pcloud_checkpoint_path = f"{scraper.pcloud_checkpoint_path}/{checkpoint_name}"
                        with scraper.pcloud_lock:
                            scraper.pcloud_upload_file(temp_checkpoint, pcloud_checkpoint_path)
            except Exception as e:
                pass  # Checkpoint kayıt hatası sessizce geç
        finally:
            # Queue'daki kalan kararları kaydet
            if len(scraper.pending_saves) > 0:
                print(f"\n💾 Queue'daki kalan {len(scraper.pending_saves)} karar kaydediliyor...")
                saved_count = 0
                while scraper.pending_saves:
                    decision_data, url = scraper.pending_saves.pop(0)
                    if scraper.save_to_sqlite(decision_data, url):
                        saved_count += 1
                print(f"  ✓ {saved_count} karar kaydedildi")
            scraper.cleanup()
            print("\n✅ Temizlik yapıldı, script sonlandırıldı.")
    
    except Exception as e:
        print(f"\n✗ Kritik hata: {e}")
        import traceback
        traceback.print_exc()
        # Checkpoint kaydet (hata durumunda)
        try:
            if 'scraper' in locals() and 'checkpoint_file' in locals() and 'query' in locals():
                checkpoint_data = {
                    'last_page': page if 'page' in locals() else 1,
                    'total_saved': total_saved if 'total_saved' in locals() else 0,
                    'total_processed': total_processed if 'total_processed' in locals() else 0,
                    'query': query,
                    'skipped_decisions': scraper.skipped_decisions,
                    'skipped_pages': scraper.skipped_pages,
                    'failed_save_decisions': scraper.failed_save_decisions,
                    'corrupted_db_files': scraper.corrupted_db_files
                }
                checkpoint_dir = os.path.dirname(checkpoint_file)
                if checkpoint_dir:
                    os.makedirs(checkpoint_dir, exist_ok=True)
                with open(checkpoint_file, 'w', encoding='utf-8') as f:
                    json.dump(checkpoint_data, f, ensure_ascii=False, indent=2)
        except Exception as e2:
            pass  # Checkpoint kayıt hatası sessizce geç
        # Cleanup'ı garanti et (hata durumunda)
        try:
            if 'scraper' in locals():
                scraper.cleanup()
        except:
            pass


if __name__ == "__main__":
    main()

