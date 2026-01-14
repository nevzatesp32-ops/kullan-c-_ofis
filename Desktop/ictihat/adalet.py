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
from concurrent.futures import ThreadPoolExecutor, as_completed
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

class YargitayScraperSQLite:
    def __init__(self):
        import sys
        sys.stdout.flush()
        
        self.base_url = "https://bedesten.adalet.gov.tr"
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
        
        # C:\Users\HP\Desktop\adalet path'i kullanılıyor (pCloud sync dışında)
        self.temp_dir = r'C:\Users\HP\Desktop\adalet'  # C:\Users\HP\Desktop\adalet dizini
        self.checkpoint_path = r'C:\Users\HP\Desktop\adalet\checkpoints'  # Checkpoint dosyaları için path
        
        # Lokal veritabanı ayarları
        self.db_base_path = r'C:\Users\HP\Desktop\adalet\Yargıtay'  # Lokal veritabanı klasör yapısı
        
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
        self.db_retry_count = {}  # Her veritabanı için deneme sayacı (db_path -> count)
        self.max_db_retries = 3  # Her veritabanı için maksimum deneme sayısı
        
        # Rate limit kontrolü
        self.rate_limit_detected = False  # Rate limit algılandığında tüm worker'ları durdurmak için
        self.rate_limit_lock = threading.Lock()  # Rate limit flag için thread-safe lock
        
        # Performans optimizasyonu: Batch yükleme
        self.dirty_databases = set()  # Yüklenmeyi bekleyen veritabanları (db_path)
        self.upload_batch_size = 10  # Her 10 kayıt sonrası yükle
        self.upload_interval = 30  # 30 saniyede bir yükle
        self.db_cache_ttl = 300  # Veritabanı cache TTL (5 dakika)
        self.last_upload_time = 0  # Son yükleme zamanı
        self.db_file_cache = {}  # Dosya cache: {db_path: (temp_path, last_modified_time)}
        
        # URL cache: {db_path: {url: bool}} - Her veritabanı için ayrı cache
        # Her dosya için URL'lerin o dosyada olup olmadığını cache'ler
        self.url_cache = {}  # URL cache: {db_path: {url: True/False}}
        self.url_cache_lock = threading.Lock()  # URL cache için thread-safe lock
        self.download_workers = 5  # Paralel indirme işçi sayısı
        self.save_workers = 5  # Paralel kayıt işçi sayısı
        
        # İstekler arası minimum bekleme süresi (rate limit'i önlemek için)
        self.min_request_delay = 1.0  # Her istekten önce en az 1 saniye bekle
        self.last_request_time = 0  # Son istek zamanı
        self.request_lock = threading.Lock()  # İstek zamanlaması için thread-safe lock
        
        # Checkpoint bilgileri (pCloud'a yükleme sonrası checkpoint oluşturmak için)
        self.current_query = None
        self.current_page = 1
        self.current_total_saved = 0
        self.current_total_processed = 0
        self.checkpoint_lock = threading.Lock()  # Checkpoint oluşturma için thread-safe lock
        
        # Yedekleme için sayaçlar (her veritabanı için ayrı)
        self.save_count = {}  # {db_path: count} - Her veritabanı için kayıt sayacı (sadece yeni kayıtlar)
        self.backup_interval = 10000  # Her 10000 kararda bir yedekleme ve pCloud'a yükleme
        self.backup_lock = threading.Lock()  # Yedekleme için thread-safe lock
        
        print("   [DEBUG] Session headers ayarlanıyor...")
        sys.stdout.flush()
        # Session headers - bedesten.adalet.gov.tr için
        # Brotli (br) encoding manual decode ediliyor
        self.session.headers.update({
            'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/142.0.0.0 Safari/537.36',
            'Accept': '*/*',
            'Accept-Language': 'tr-TR,tr;q=0.9,en-US;q=0.8,en;q=0.7',
            'Accept-Encoding': 'gzip, deflate, br, zstd',
            'Content-Type': 'application/json; charset=utf-8',
            'Origin': 'https://mevzuat.adalet.gov.tr',
            'Referer': 'https://mevzuat.adalet.gov.tr/',
            'adaletapplicationname': 'UyapMevzuat',
            'Connection': 'keep-alive',
            'Host': 'bedesten.adalet.gov.tr',
            'sec-ch-ua': '"Chromium";v="142", "Google Chrome";v="142", "Not_A Brand";v="99"',
            'sec-ch-ua-mobile': '?0',
            'sec-ch-ua-platform': '"Windows"',
            'sec-fetch-dest': 'empty',
            'sec-fetch-mode': 'cors',
            'sec-fetch-site': 'same-site'
        })
        
        print("   [DEBUG] Klasörler oluşturuluyor...")
        sys.stdout.flush()
        print(f"   [DEBUG] Lokal depolama kullanılıyor")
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
            initial_response = self.session.get(f"{self.base_url}/", timeout=60)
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
        
        # Arka plan yükleme thread'i kaldırıldı - sadece manuel yükleme yapılıyor
    
    def wait_before_request(self):
        """İstekler arası minimum bekleme süresi - rate limit'i önlemek için"""
        with self.request_lock:
            current_time = time.time()
            time_since_last = current_time - self.last_request_time
            if time_since_last < self.min_request_delay:
                wait_time = self.min_request_delay - time_since_last
                time.sleep(wait_time)
            self.last_request_time = time.time()
    
    def wait_with_save(self, wait_time=10, checkpoint_file=None, checkpoint_data=None, total_saved=None):
        """Captcha bekleme süresinde bekleyen kararları periyodik olarak kaydet ve önceki hatalı kararları dene"""
        import json
        import os
        start_time = time.time()
        saved_count = 0
        total_in_queue = len(self.pending_saves)
        period_interval = 2  # Her 2 saniyede bir periyot (daha fazla karar kaydedilebilir)
        
        # Bekleme başında dirty_databases sayısını kaydet (pCloud'a yükleme kontrolü için)
        initial_dirty_count = len(self.dirty_databases)
        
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
            if batch_size > 0:
                batch_items = []
                for _ in range(batch_size):
                    if not self.pending_saves:
                        break
                    batch_items.append(self.pending_saves.pop(0))
                
                saved_now = self.save_pending_batch(batch_items, total_saved=total_saved)
                if saved_now > 0:
                    saved_count += saved_now
                    period_saved += saved_now
            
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
                    elif failed.get('needs_redownload'):
                        # Yeniden indirme gerekiyor
                        url = failed['url']
                        if not url.startswith('http'):
                            url = f"{self.base_url}/{url}"
                        
                        with self.print_lock:
                            print(f"  🔄 Yeniden indiriliyor: {failed.get('title', url)[:50]}...")
                        try:
                            decision_detail = self.get_decision_detail(url)
                            if decision_detail:
                                if self.save_to_sqlite(decision_detail, url):
                                    self.failed_save_decisions.remove(failed)
                                    saved_count += 1
                                    failed_retry_count += 1
                                    if total_saved is not None:
                                        total_saved[0] += 1
                                    with self.print_lock:
                                        print(f"  ✅ Yeniden indirildi ve kaydedildi (Kalan: {len(self.failed_save_decisions)})")
                            else:
                                with self.print_lock:
                                    print(f"  ⚠ Yeniden indirme başarısız: {url[:50]}...")
                        except Exception as redownload_error:
                            with self.print_lock:
                                print(f"  ✗ Yeniden indirme hatası: {redownload_error}")
                            continue
                    else:
                        # decision_data yoksa ve needs_redownload de yoksa atla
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
            
            # Batch yükleme kontrolü kaldırıldı - sadece manuel yükleme yapılıyor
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
            
            # Checkpoint oluşturma artık pCloud'a yükleme sonrası yapılacak (upload_dirty_databases içinde)
            
            # Periyot sonuna kadar bekle
            period_elapsed = time.time() - period_start
            if period_elapsed < period_interval and period < num_periods - 1:
                time.sleep(period_interval - period_elapsed)
                period_start = time.time()
        
        # Kalan queue'yu kaydet (eğer varsa)
        if self.pending_saves:
            batch_items = self.pending_saves[:]
            self.pending_saves.clear()
            remaining_saved = self.save_pending_batch(batch_items, total_saved=total_saved)
            if remaining_saved > 0:
                saved_count += remaining_saved
                with self.print_lock:
                    print(f"  💾 Kalan {remaining_saved} karar kaydedildi")
        
        # Toplam süreyi kontrol et
        total_elapsed = time.time() - start_time
        if total_elapsed < wait_time:
            time.sleep(wait_time - total_elapsed)
        
        if saved_count > 0:
            with self.print_lock:
                print(f"  ✓ Bekleme sırasında toplam {saved_count} karar kaydedildi (Kalan: {len(self.pending_saves)} queue, {len(self.failed_save_decisions)} failed)")
        
        # pCloud'a yükleme olup olmadığını kontrol et (dirty_databases azalmışsa yükleme olmuştur)
        final_dirty_count = len(self.dirty_databases)
        # pCloud yükleme devre dışı - checkpoint oluşturma gerekmiyor
        
        # Kalan sürede bozuk veritabanı dosyalarını kontrol et ve düzeltmeyi dene
        elapsed = time.time() - start_time
        remaining = wait_time - elapsed
        if remaining > 2:  # En az 2 saniye kaldıysa veritabanı kontrolü yap
            # P klasörü kaldırıldı - artık pCloud kullanılıyor
            # Veritabanı düzeltme işlemleri pCloud üzerinden yapılacak (gerekirse)
            pass
    
    def save_pending_batch(self, items: list, total_saved: Optional[List[int]] = None) -> int:
        """pending_saves listesini toplu kaydet (veritabanlarına göre ayrıştırıp batch insert)"""
        if not items:
            return 0
        
        # items: [(decision_data, url), ...] formatında
        # decision_data'ları çıkar
        decisions_list = []
        for item in items:
            decision_data, url = item
            # URL'yi decision_data'ya ekle (eğer yoksa)
            if 'url' not in decision_data or not decision_data.get('url'):
                decision_data['url'] = url
            decisions_list.append(decision_data)
        
        # Toplu kayıt (veritabanlarına göre ayrıştırıp batch insert)
        saved_count = self.save_to_sqlite_batch(decisions_list)
        
        # total_saved güncelle
        if total_saved is not None:
            total_saved[0] += saved_count
        
        return saved_count
    
    def reset_session(self):
        """Session'ı yeniden başlat ve yeni cookie al (captcha hatası için)"""
        import sys
        try:
            print("   🔄 Session yeniden başlatılıyor (cookie temizleniyor)...")
            sys.stdout.flush()
            
            # Eski session'ı kapat
            self.session.close()
            
            # Eski bağlantıların tamamen kapanması için kısa bir bekleme
            time.sleep(0.5)  # 500ms bekle
            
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
            
            # Headers'ı ayarla - bedesten.adalet.gov.tr Yargıtay formatı
            self.session.headers.update({
                'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/142.0.0.0 Safari/537.36',
                'Accept': '*/*',
                'Accept-Language': 'tr-TR,tr;q=0.9,en-US;q=0.8,en;q=0.7',
                'Accept-Encoding': 'gzip, deflate, br, zstd',
                'Content-Type': 'application/json; charset=utf-8',
                'Origin': 'https://mevzuat.adalet.gov.tr',
                'Referer': 'https://mevzuat.adalet.gov.tr/',
                'adaletapplicationname': 'UyapMevzuat',
                'Connection': 'keep-alive',
                'Host': 'bedesten.adalet.gov.tr',
                'sec-ch-ua': '"Chromium";v="142", "Google Chrome";v="142", "Not_A Brand";v="99"',
                'sec-ch-ua-mobile': '?0',
                'sec-ch-ua-platform': '"Windows"',
                'sec-fetch-dest': 'empty',
                'sec-fetch-mode': 'cors',
                'sec-fetch-site': 'same-site'
            })
            
            # Yeni cookie almak için ana sayfaya istek gönder (retry ile)
            max_retries = 3
            for retry in range(max_retries):
                try:
                    # İstekler arası bekleme
                    self.wait_before_request()
                    initial_response = self.session.get(f"{self.base_url}/", timeout=60)
                    
                    # 200 (OK) veya 404 (Not Found) durumlarında cookie alınabilir
                    # 404 durumu bazı mahkemelerde (örn: 1. Hukuk Dairesi) normal olabilir
                    if initial_response.status_code == 200:
                        print("   ✓ Yeni cookie alındı")
                        sys.stdout.flush()
                        return True
                    elif initial_response.status_code == 404:
                        # 404 durumunda da cookie alınmış olabilir, devam et
                        print("   ✓ Yeni cookie alındı (404 yanıtı normal)")
                        sys.stdout.flush()
                        return True
                    else:
                        # Diğer durumlar için de cookie alınmış olabilir, sessizce devam et
                        return True
                except (requests.exceptions.ConnectionError, requests.exceptions.ProtocolError) as e:
                    if retry < max_retries - 1:
                        wait_time = (retry + 1) * 2  # 2s, 4s, 6s
                        print(f"   ⚠ Bağlantı hatası, {wait_time} saniye bekleniyor (Deneme {retry + 1}/{max_retries})...")
                        sys.stdout.flush()
                        time.sleep(wait_time)
                    else:
                        # Son denemede de hata olursa yukarı fırlat
                        raise
                        
        except Exception as e:
            print(f"   ⚠ Session yeniden başlatma hatası: {e}")
            sys.stdout.flush()
            return False
    
    # ========== Arama Fonksiyonları ==========
    
    def search(self, query: str = "", retry_count: int = 0, mahkeme_info: Dict = None) -> Optional[Dict]:
        """Arama yap ve sonuç sayısını al - bedesten.adalet.gov.tr Yargıtay formatı"""
        import sys
        import json
        
        if mahkeme_info:
            mahkeme_name = mahkeme_info.get("name", "Mahkeme")
            print(f"🔍 Arama yapılıyor: {mahkeme_name}...")
        else:
            print(f"🔍 Arama yapılıyor: '{query}'...")
        sys.stdout.flush()
        
        # Direkt searchDocuments endpoint'ini kullan (detayliArama gerekmez)
        # İlk sayfayı çekerek toplam sonuç sayısını al
        json_response = self.get_search_results(query, page=1, page_size=1, mahkeme_info=mahkeme_info)
        
        if not json_response:
            # Retry mekanizması - sunucu yanıt vermiyorsa tekrar dene
            if retry_count < 3:  # Max 3 retry
                wait_time = (retry_count + 1) * 5  # 5s, 10s, 15s
                print(f"  ⚠ Arama sonucu alınamadı (None) - {retry_count + 1}/3 tekrar deneniyor...")
                print(f"  ⏸️  {wait_time} saniye bekleniyor...")
                time.sleep(wait_time)
                # Session'ı yeniden başlat
                self.reset_session()
                return self.search(query, retry_count=retry_count + 1, mahkeme_info=mahkeme_info)
            else:
                print("  ✗ Arama sonucu alınamadı - Max retry sayısına ulaşıldı")
                return None
        
        # Metadata'dan captcha ve diğer hata kontrolleri
        metadata = json_response.get('metadata', {})
        fmt_type = metadata.get('FMTY', '')
        fmte = metadata.get('FMTE', '')
        fmc = metadata.get('FMC', '')
        
        if fmt_type == 'ERROR':
            if 'DisplayCaptcha' in str(fmte):
                # Captcha hatası
                self.captcha_count += 1
                self.last_captcha_time = time.time()
                
                print(f"  ⚠ Captcha hatası (arama) - Toplam: {self.captcha_count}")
                print(f"  ⏸️  10 saniye bekleniyor (bekleyen kararlar kaydediliyor), sonra tekrar denenecek...")
                self.wait_with_save(10)
                
                # Session'ı yeniden başlat (yeni cookie al)
                self.reset_session()
                
                # Tekrar dene (recursive call)
                print(f"  🔄 Arama tekrar deneniyor...")
                return self.search(query, retry_count=0, mahkeme_info=mahkeme_info)  # Captcha için retry_count sıfırla
            else:
                # Diğer hata türleri (Runtime exception, vb.)
                print(f"  ✗ Sunucu hatası (arama): {fmc}")
                print(f"   Hata mesajı: {fmte}")
                if mahkeme_info:
                    print(f"   Mahkeme: {mahkeme_info.get('name', 'N/A')}")
                
                # Retry mekanizması - bazı hatalar geçici olabilir
                if retry_count < 2:  # Max 2 retry (captcha'dan daha az)
                    wait_time = (retry_count + 1) * 5  # 5s, 10s
                    print(f"  ⏸️  {wait_time} saniye bekleniyor, tekrar deneniyor...")
                    time.sleep(wait_time)
                    # Session'ı yeniden başlat
                    self.reset_session()
                    return self.search(query, retry_count=retry_count + 1, mahkeme_info=mahkeme_info)
                else:
                    print(f"  ✗ Max retry sayısına ulaşıldı, None döndürülüyor")
                    return None
        
        if 'data' in json_response:
            data = json_response.get('data', {})
            
            # None kontrolü - retry mekanizması ekle
            if data is None:
                # Retry mekanizması - sunucu yanıt vermiyorsa tekrar dene
                if retry_count < 3:  # Max 3 retry
                    wait_time = (retry_count + 1) * 5  # 5s, 10s, 15s
                    print(f"  ⚠ Data None, boş sonuç - {retry_count + 1}/3 tekrar deneniyor...")
                    print(f"  ⏸️  {wait_time} saniye bekleniyor...")
                    # Debug: Response içeriğini göster
                    print(f"  🔍 Debug: json_response keys: {list(json_response.keys()) if isinstance(json_response, dict) else 'Not a dict'}")
                    print(f"  🔍 Debug: json_response type: {type(json_response)}")
                    if isinstance(json_response, dict):
                        print(f"  🔍 Debug: metadata: {json_response.get('metadata', {})}")
                        if mahkeme_info:
                            print(f"  🔍 Debug: mahkeme_info: {mahkeme_info.get('name', 'N/A')}")
                    time.sleep(wait_time)
                    # Session'ı yeniden başlat
                    self.reset_session()
                    return self.search(query, retry_count=retry_count + 1, mahkeme_info=mahkeme_info)
                else:
                    print("  ✗ Data None - Max retry sayısına ulaşıldı")
                    # Debug: Son denemede de response içeriğini göster
                    print(f"  🔍 Debug: json_response keys: {list(json_response.keys()) if isinstance(json_response, dict) else 'Not a dict'}")
                    print(f"  🔍 Debug: json_response type: {type(json_response)}")
                    if isinstance(json_response, dict):
                        print(f"  🔍 Debug: metadata: {json_response.get('metadata', {})}")
                        print(f"  🔍 Debug: Full response (first 500 chars): {str(json_response)[:500]}")
                        if mahkeme_info:
                            print(f"  🔍 Debug: mahkeme_info: {mahkeme_info.get('name', 'N/A')}")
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
            # 'data' anahtarı yok - retry mekanizması ekle
            if retry_count < 3:  # Max 3 retry
                wait_time = (retry_count + 1) * 5  # 5s, 10s, 15s
                print(f"  ⚠ 'data' anahtarı bulunamadı - {retry_count + 1}/3 tekrar deneniyor...")
                print(f"  ⏸️  {wait_time} saniye bekleniyor...")
                # Debug: Response içeriğini göster
                print(f"  🔍 Debug: json_response keys: {list(json_response.keys()) if isinstance(json_response, dict) else 'Not a dict'}")
                print(f"  🔍 Debug: json_response type: {type(json_response)}")
                if isinstance(json_response, dict):
                    print(f"  🔍 Debug: metadata: {json_response.get('metadata', {})}")
                    print(f"  🔍 Debug: Full response (first 500 chars): {str(json_response)[:500]}")
                    if mahkeme_info:
                        print(f"  🔍 Debug: mahkeme_info: {mahkeme_info.get('name', 'N/A')}")
                time.sleep(wait_time)
                # Session'ı yeniden başlat
                self.reset_session()
                return self.search(query, retry_count=retry_count + 1, mahkeme_info=mahkeme_info)
            else:
                print(f"✗ Arama sonuçları alınamadı: 'data' anahtarı bulunamadı - Max retry sayısına ulaşıldı")
                # Debug: Son denemede de response içeriğini göster
                print(f"  🔍 Debug: json_response keys: {list(json_response.keys()) if isinstance(json_response, dict) else 'Not a dict'}")
                print(f"  🔍 Debug: json_response type: {type(json_response)}")
                if isinstance(json_response, dict):
                    print(f"  🔍 Debug: metadata: {json_response.get('metadata', {})}")
                    print(f"  🔍 Debug: Full response (first 500 chars): {str(json_response)[:500]}")
                    if mahkeme_info:
                        print(f"  🔍 Debug: mahkeme_info: {mahkeme_info.get('name', 'N/A')}")
                return None
    
    def get_search_results(self, query: str = "", page: int = 1, page_size: int = 100, retry_count: int = 0, mahkeme_info: Dict = None) -> Optional[Dict]:
        """Arama sonuçlarını al - bedesten.adalet.gov.tr Yargıtay formatı (JSON)"""
        import json
        
        # Sonuç listesi için endpoint
        url = f"{self.base_url}/emsal-karar/searchDocuments"
        
        # Mahkeme bilgisi varsa özel payload, yoksa genel arama - Yargıtay formatı
        if mahkeme_info:
            # mahkeme_info'dan daire (birim) adını al
            birim_adi = mahkeme_info.get("name", "") or mahkeme_info.get("daire", "") or mahkeme_info.get("birimAdi", "")
            payload_data = {
                "pageSize": page_size,
                "pageNumber": page,
                "orderBy": "kararTarihi",
                "sortOrder": "desc"
            }
            # Query varsa phrase alanına ekle
            if query and query.strip():
                payload_data["phrase"] = query.strip()
            # Birim adı varsa ekle
            if birim_adi:
                payload_data["birimAdi"] = birim_adi
            
            payload = {
                "applicationName": "UyapMevzuat",
                "data": payload_data,
                "paging": True
            }
            # Debug: Payload'ı göster (ilk sayfa için)
            if page == 1:
                print(f"  🔍 Debug: Payload gönderiliyor (sayfa {page}):")
                print(f"  {json.dumps(payload, ensure_ascii=False, indent=2)}")
                print(f"  🔍 Debug: URL: {url}")
        else:
            # Genel arama - Yargıtay formatı
            payload_data = {
                "pageSize": page_size,
                "pageNumber": page,
                "orderBy": "kararTarihi",
                "sortOrder": "desc"
            }
            # Query varsa phrase alanına ekle
            if query and query.strip():
                payload_data["phrase"] = query.strip()
            
            payload = {
                "applicationName": "UyapMevzuat",
                "data": payload_data,
                "paging": True
            }
        
        # Timeout süresini 60 saniye olarak sabitle
        timeout = 60
        
        try:
            # İstekler arası minimum bekleme (rate limit'i önlemek için)
            self.wait_before_request()
            
            # Session otomatik olarak JSESSIONID cookie'sini gönderir
            response = self.session.post(url, json=payload, timeout=timeout)
            
            # Response içeriğini kontrol et
            # Brotli encoding kontrolü
            content_encoding = response.headers.get('Content-Encoding', '').lower()
            
            if content_encoding == 'br' and BROTLI_AVAILABLE:
                # Eğer decode başarısız olursa response.text'e düş
                try:
                    response_text = brotli.decompress(response.content).decode('utf-8')
                except Exception:
                    # Brotli decode başarısız, response.text'e geç (normal fallback)
                    response_text = response.text
            else:
                response_text = response.text
            
            # ÖNEMLİ: Status code'a bakmadan önce JSON'u parse et ve data'yı kontrol et
            # Çünkü hata uyarısı olsa bile data içinde sonuçlar olabilir
            if not response_text or response_text.strip() == '':
                print(f"✗ Response boş!")
                print(f"  🔍 Debug: Status code: {response.status_code}")
                print(f"  🔍 Debug: Headers: {dict(response.headers)}")
                if mahkeme_info:
                    print(f"  🔍 Debug: mahkeme_info: {mahkeme_info.get('name', 'N/A')}")
                return None
            
            try:
                # JSON response parse et - status code'a bakmadan
                # Çünkü hata uyarısı olsa bile data içinde sonuçlar olabilir
                json_data = json.loads(response_text)
                
                # None kontrolü
                if json_data is None:
                    print(f"  ⚠ JSON parse sonucu None döndü")
                    if mahkeme_info:
                        print(f"   Mahkeme: {mahkeme_info.get('name', 'N/A')}")
                    # Retry yap
                    if retry_count < 2:
                        wait_time = (retry_count + 1) * 5
                        print(f"  ⏸️  {wait_time} saniye bekleniyor, tekrar deneniyor... ({retry_count + 1}/2)")
                        time.sleep(wait_time)
                        self.reset_session()
                        return self.get_search_results(query, page, page_size, retry_count=retry_count + 1, mahkeme_info=mahkeme_info)
                    return None
                
                # Yeni API formatına göre dönüştür: data.emsalKararList -> data.data
                # Önce data içinde sonuçlar var mı kontrol et
                has_data = False
                if isinstance(json_data, dict) and 'data' in json_data:
                    if isinstance(json_data['data'], dict) and 'emsalKararList' in json_data['data']:
                        emsal_karar_list = json_data['data'].get('emsalKararList', [])
                        if emsal_karar_list and len(emsal_karar_list) > 0:
                            has_data = True
                    elif isinstance(json_data['data'], dict) and 'data' in json_data['data']:
                        data_list = json_data['data'].get('data', [])
                        if data_list and len(data_list) > 0:
                            has_data = True
                
                # Eğer data içinde sonuçlar varsa, formatı dönüştür
                if isinstance(json_data, dict) and 'data' in json_data and isinstance(json_data['data'], dict) and 'emsalKararList' in json_data['data']:
                    # Yeni formatı eski formata dönüştür (uyumluluk için)
                    emsal_karar_list = json_data['data'].get('emsalKararList', [])
                    total = json_data['data'].get('total', 0)
                    start = json_data['data'].get('start', 0)
                    
                    # Eski formata dönüştür
                    json_data = {
                        'data': {
                            'data': emsal_karar_list,
                            'recordsTotal': total,
                            'recordsFiltered': total
                        },
                        'metadata': json_data.get('metadata', {})
                    }
                    # Format dönüştürme sonrası has_data'yı güncelle
                    if emsal_karar_list and len(emsal_karar_list) > 0:
                        has_data = True
                
                # Format dönüştürme sonrası has_data kontrolü (eski format için)
                if not has_data and isinstance(json_data, dict) and 'data' in json_data:
                    if isinstance(json_data['data'], dict) and 'data' in json_data['data']:
                        data_list = json_data['data'].get('data', [])
                        if data_list and len(data_list) > 0:
                            has_data = True
                
                # Captcha ve diğer hata kontrolleri
                metadata = json_data.get('metadata', {})
                fmt_type = metadata.get('FMTY', '')
                fmte = metadata.get('FMTE', '')
                fmc = metadata.get('FMC', '')
                
                # ÖNEMLİ: Eğer data içinde sonuçlar varsa, hata mesajı olsa bile devam et
                if fmt_type == 'ERROR':
                    if 'DisplayCaptcha' in str(fmte):
                        # Captcha hatası - data olsa bile captcha için retry yap
                        self.captcha_count += 1
                        self.last_captcha_time = time.time()
                        
                        print(f"  ⚠ Captcha hatası (sayfa {page}) - Toplam: {self.captcha_count}")
                        print(f"  ⏸️  10 saniye bekleniyor (bekleyen kararlar kaydediliyor), sonra tekrar denenecek...")
                        self.wait_with_save(10)
                        
                        # Session'ı yeniden başlat (yeni cookie al)
                        self.reset_session()
                        
                        # Tekrar dene (recursive call)
                        print(f"  🔄 Sayfa {page} tekrar deneniyor...")
                        return self.get_search_results(query, page, page_size, retry_count=0, mahkeme_info=mahkeme_info)  # Captcha için retry_count sıfırla
                    elif has_data:
                        # Hata mesajı var ama data içinde sonuçlar var - devam et
                        print(f"  ⚠ Hata uyarısı var (sayfa {page}): {fmc}")
                        print(f"   Hata mesajı: {fmte}")
                        print(f"   Ancak data içinde sonuçlar bulundu, devam ediliyor...")
                        if mahkeme_info:
                            print(f"   Mahkeme: {mahkeme_info.get('name', 'N/A')}")
                        # Data varsa devam et, hata mesajını görmezden gel
                    else:
                        # Diğer hata türleri ve data yok - retry yap
                        print(f"  ✗ Sunucu hatası (sayfa {page}): {fmc}")
                        print(f"   Hata mesajı: {fmte}")
                        if mahkeme_info:
                            print(f"   Mahkeme: {mahkeme_info.get('name', 'N/A')}")
                        
                        # Hata durumunda ve data yoksa retry yap
                        if retry_count < 3:  # Max 3 retry
                            wait_times = [20, 40, 60]  # 20s, 40s, 60s
                            wait_time = wait_times[retry_count]
                            print(f"  ⏸️  {wait_time} saniye bekleniyor, tekrar deneniyor... ({retry_count + 1}/3)")
                            time.sleep(wait_time)
                            # Session'ı yeniden başlat
                            self.reset_session()
                            return self.get_search_results(query, page, page_size, retry_count=retry_count + 1, mahkeme_info=mahkeme_info)
                        else:
                            print(f"  ✗ Max retry sayısına ulaşıldı, None döndürülüyor")
                            return None
                
                # Status code kontrolü - eğer 200 değilse ama data varsa uyarı ver ama devam et
                if response.status_code != 200:
                    if has_data:
                        print(f"  ⚠ Status code {response.status_code} (ancak data içinde sonuçlar bulundu, devam ediliyor)")
                    else:
                        # Status code 200 değil ve data yok - özel durumları kontrol et
                        if response.status_code == 404:
                            print(f"  ⚠ Sayfa bulunamadı (404) - muhtemelen son sayfa")
                            return None
                        elif response.status_code == 429:
                            # Rate limit - exponential backoff ile retry yap
                            if retry_count < 5:
                                wait_time = 30 * (2 ** retry_count)
                                print(f"  ⚠ Rate limit (429) - {wait_time} saniye bekleniyor, tekrar deneniyor... ({retry_count + 1}/5)")
                                time.sleep(wait_time)
                                self.reset_session()
                                return self.get_search_results(query, page, page_size, retry_count=retry_count + 1, mahkeme_info=mahkeme_info)
                            else:
                                print(f"  ✗ Rate limit (429) - Max retry sayısına ulaşıldı")
                                return None
                        elif response.status_code == 503:
                            # Service Unavailable - geçici hata, retry yap
                            if retry_count < 5:
                                wait_time = (retry_count + 1) * 10
                                print(f"  ⚠ Service Unavailable (503) - {wait_time} saniye bekleniyor, tekrar deneniyor... ({retry_count + 1}/5)")
                                if mahkeme_info:
                                    print(f"   Mahkeme: {mahkeme_info.get('name', 'N/A')}")
                                time.sleep(wait_time)
                                self.reset_session()
                                return self.get_search_results(query, page, page_size, retry_count=retry_count + 1, mahkeme_info=mahkeme_info)
                            else:
                                print(f"  ✗ Service Unavailable (503) - Max retry sayısına ulaşıldı")
                                if mahkeme_info:
                                    print(f"   Mahkeme: {mahkeme_info.get('name', 'N/A')}")
                                return None
                        elif response.status_code >= 500:
                            # Diğer sunucu hataları (500, 502, 504, vb.) - geçici hata, retry yap
                            if retry_count < 3:
                                wait_time = (retry_count + 1) * 10
                                print(f"  ⚠ Sunucu hatası ({response.status_code}) - {wait_time} saniye bekleniyor, tekrar deneniyor... ({retry_count + 1}/3)")
                                if mahkeme_info:
                                    print(f"   Mahkeme: {mahkeme_info.get('name', 'N/A')}")
                                time.sleep(wait_time)
                                self.reset_session()
                                return self.get_search_results(query, page, page_size, retry_count=retry_count + 1, mahkeme_info=mahkeme_info)
                            else:
                                print(f"  ✗ Sunucu hatası ({response.status_code}) - Max retry sayısına ulaşıldı")
                                if mahkeme_info:
                                    print(f"   Mahkeme: {mahkeme_info.get('name', 'N/A')}")
                                return None
                        else:
                            # Diğer hatalar
                            print(f"  ⚠ Status code {response.status_code} ve data yok")
                            if retry_count < 2:
                                wait_time = (retry_count + 1) * 5
                                print(f"  ⏸️  {wait_time} saniye bekleniyor, tekrar deneniyor... ({retry_count + 1}/2)")
                                time.sleep(wait_time)
                                self.reset_session()
                                return self.get_search_results(query, page, page_size, retry_count=retry_count + 1, mahkeme_info=mahkeme_info)
                            return None
                
                # Debug: json_data içeriğini kontrol et
                if json_data is None:
                    print(f"  🔍 Debug: json_data None döndü!")
                    print(f"  🔍 Debug: response_text (ilk 500 chars): {response_text[:500]}")
                    if mahkeme_info:
                        print(f"  🔍 Debug: mahkeme_info: {mahkeme_info.get('name', 'N/A')}")
                elif isinstance(json_data, dict):
                    if 'data' not in json_data:
                        print(f"  🔍 Debug: json_data'da 'data' anahtarı yok!")
                        print(f"  🔍 Debug: json_data keys: {list(json_data.keys())}")
                        print(f"  🔍 Debug: metadata: {json_data.get('metadata', {})}")
                        if mahkeme_info:
                            print(f"  🔍 Debug: mahkeme_info: {mahkeme_info.get('name', 'N/A')}")
                    elif json_data.get('data') is None:
                        print(f"  🔍 Debug: json_data['data'] None!")
                        print(f"  🔍 Debug: json_data keys: {list(json_data.keys())}")
                        print(f"  🔍 Debug: metadata: {json_data.get('metadata', {})}")
                        if mahkeme_info:
                            print(f"  🔍 Debug: mahkeme_info: {mahkeme_info.get('name', 'N/A')}")
                
                return json_data
            except json.JSONDecodeError as json_err:
                    print(f"✗ JSON parse hatası: {json_err}")
                    print(f"   Response text (ilk 1000 karakter): {response_text[:1000]}")
                    print(f"   Response tam uzunluk: {len(response_text)}")
                    
                    # "Too Many Requests" hatasını özel olarak ele al
                    if "Too Many Requests" in response_text or response.status_code == 429:
                        print(f"   ⚠ Rate limit (429) - Too Many Requests hatası algılandı")
                        if retry_count < 5:
                            # Exponential backoff: 60s, 120s, 240s, 480s, 960s
                            wait_time = 60 * (2 ** retry_count)
                            print(f"  ⏸️  {wait_time} saniye bekleniyor, tekrar deneniyor... ({retry_count + 1}/5)")
                            time.sleep(wait_time)
                            self.reset_session()
                            return self.get_search_results(query, page, page_size, retry_count=retry_count + 1, mahkeme_info=mahkeme_info)
                        else:
                            print(f"  ✗ Rate limit (429) - Max retry sayısına ulaşıldı")
                            return None
                    
                    # HTML response olabilir, kontrol et
                    if response_text.strip().startswith('<'):
                        print(f"   ⚠ Response HTML formatında görünüyor (hata sayfası olabilir)")
                    if mahkeme_info:
                        print(f"  🔍 Debug: mahkeme_info: {mahkeme_info.get('name', 'N/A')}")
                    return None
        except requests.exceptions.Timeout as timeout_err:
            # Timeout hatası - retry yap
            if retry_count < 3:  # Max 3 retry
                print(f"  ⚠ Timeout hatası (sayfa {page}, timeout={timeout}s) - {retry_count + 1}/3 tekrar deneniyor...")
                time.sleep(2)  # Kısa bekleme
                return self.get_search_results(query, page, page_size, retry_count=retry_count + 1)
            else:
                print(f"✗ Timeout hatası (sayfa {page}) - Max retry sayısına ulaşıldı")
                return None
        except requests.exceptions.ConnectionError as conn_err:
            # Bağlantı hatası - retry yap
            if retry_count < 2:  # Max 2 retry
                print(f"  ⚠ Bağlantı hatası (sayfa {page}) - {retry_count + 1}/2 tekrar deneniyor...")
                time.sleep(5)  # Biraz daha uzun bekleme
                # Session'ı yeniden başlat
                self.reset_session()
                return self.get_search_results(query, page, page_size, retry_count=retry_count + 1)
            else:
                print(f"✗ Bağlantı hatası (sayfa {page}) - Max retry sayısına ulaşıldı")
                return None
        except Exception as e:
            error_msg = str(e).lower()
            # Timeout içeren diğer hatalar
            if "timeout" in error_msg and retry_count < 3:
                print(f"  ⚠ Timeout hatası (sayfa {page}) - {retry_count + 1}/3 tekrar deneniyor...")
                time.sleep(2)
                return self.get_search_results(query, page, page_size, retry_count=retry_count + 1)
            
            print(f"✗ Sonuç alma hatası: {e}")
            import traceback
            traceback.print_exc()
            return None
    
    def parse_results(self, json_response: Dict) -> Tuple[List[Dict], int, int]:
        """Arama sonuçlarını parse et - bedesten.adalet.gov.tr Yargıtay JSON formatı"""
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
                    # Karar bilgilerini çıkar - yeni API formatı
                    karar_id = item.get('documentId', '') or item.get('id', '')
                    
                    # Boş ID kontrolü - eğer ID yoksa veya boşsa bu item'ı atla
                    if not karar_id or not str(karar_id).strip():
                        continue
                    
                    # Yeni API field isimleri
                    daire = item.get('birimAdi', '') or item.get('daire', '')
                    esas_no = item.get('esasNo', '')
                    karar_no = item.get('kararNo', '')
                    karar_tarihi = item.get('kararTarihiStr', '') or item.get('kararTarihi', '')
                    durum = item.get('kesinlesmeDurumu', '') or item.get('durum', '')
                    
                    # Başlık oluştur
                    title = f"{daire} - E. {esas_no} K. {karar_no} T. {karar_tarihi}"
                    
                    # URL oluştur (documentId ile - karar detay endpoint'i getDocumentContent)
                    url = f"{self.base_url}/emsal-karar/getDocumentContent?documentId={karar_id}"
                    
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
    
    # ========== Mevzuat Arama ==========
    
    def get_mevzuat_search_results(self, query: str = "", page: int = 1, page_size: int = 100, retry_count: int = 0) -> Optional[Dict]:
        """Mevzuat arama sonuçlarını al - bedesten.adalet.gov.tr Mevzuat formatı (JSON)"""
        import json
        
        # Mevzuat arama endpoint'i
        url = f"{self.base_url}/mevzuat/searchDocuments"
        
        # Payload hazırla
        payload_data = {
            "pageSize": page_size,
            "pageNumber": page,
            "orderBy": "resmiGazeteTarihi",
            "sortOrder": "desc"
        }
        # Query varsa phrase alanına ekle
        if query and query.strip():
            payload_data["phrase"] = query.strip()
        
        payload = {
            "applicationName": "UyapMevzuat",
            "data": payload_data,
            "paging": True
        }
        
        # Timeout süresini 60 saniye olarak sabitle
        timeout = 60
        
        try:
            # Mevzuat için özel headers
            headers = {
                "adaletapplicationname": "UyapMevzuat",
                "origin": "https://mevzuat.adalet.gov.tr",
                "referer": "https://mevzuat.adalet.gov.tr/",
                "content-type": "application/json; charset=utf-8"
            }
            
            # İstekler arası minimum bekleme (rate limit'i önlemek için)
            self.wait_before_request()
            # Session otomatik olarak JSESSIONID cookie'sini gönderir
            response = self.session.post(url, json=payload, headers=headers, timeout=timeout)
            
            # Response içeriğini kontrol et
            # Brotli encoding kontrolü
            content_encoding = response.headers.get('Content-Encoding', '').lower()
            
            if content_encoding == 'br' and BROTLI_AVAILABLE:
                # Eğer decode başarısız olursa response.text'e düş
                try:
                    response_text = brotli.decompress(response.content).decode('utf-8')
                except Exception:
                    # Brotli decode başarısız, response.text'e geç (normal fallback)
                    response_text = response.text
            else:
                response_text = response.text
            
            if response.status_code == 200:
                # Response boş mu kontrol et
                if not response_text or response_text.strip() == '':
                    print(f"✗ Mevzuat response boş!")
                    print(f"  🔍 Debug: Status code: {response.status_code}")
                    return None
                
                try:
                    # JSON response parse et
                    json_data = json.loads(response_text)
                    
                    # None kontrolü
                    if json_data is None:
                        print(f"  ⚠ Mevzuat JSON parse sonucu None döndü")
                        # Retry yap
                        if retry_count < 2:
                            wait_time = (retry_count + 1) * 5
                            print(f"  ⏸️  {wait_time} saniye bekleniyor, tekrar deneniyor... ({retry_count + 1}/2)")
                            time.sleep(wait_time)
                            self.reset_session()
                            return self.get_mevzuat_search_results(query, page, page_size, retry_count=retry_count + 1)
                        return None
                    
                    # Captcha ve diğer hata kontrolleri
                    metadata = json_data.get('metadata', {})
                    fmt_type = metadata.get('FMTY', '')
                    fmte = metadata.get('FMTE', '')
                    fmc = metadata.get('FMC', '')
                    
                    if fmt_type == 'ERROR':
                        if 'DisplayCaptcha' in str(fmte):
                            # Captcha hatası
                            self.captcha_count += 1
                            self.last_captcha_time = time.time()
                            
                            print(f"  ⚠ Mevzuat captcha hatası (sayfa {page}) - Toplam: {self.captcha_count}")
                            print(f"  ⏸️  10 saniye bekleniyor, sonra tekrar denenecek...")
                            self.wait_with_save(10)
                            
                            # Session'ı yeniden başlat (yeni cookie al)
                            self.reset_session()
                            
                            # Tekrar dene (recursive call)
                            print(f"  🔄 Mevzuat sayfa {page} tekrar deneniyor...")
                            return self.get_mevzuat_search_results(query, page, page_size, retry_count=0)
                        else:
                            # Diğer hata türleri
                            print(f"  ✗ Mevzuat sunucu hatası (sayfa {page}): {fmc}")
                            print(f"   Hata mesajı: {fmte}")
                            
                            # Retry mekanizması
                            if retry_count < 2:
                                wait_time = (retry_count + 1) * 5
                                print(f"  ⏸️  {wait_time} saniye bekleniyor, tekrar deneniyor...")
                                time.sleep(wait_time)
                                self.reset_session()
                                return self.get_mevzuat_search_results(query, page, page_size, retry_count=retry_count + 1)
                            else:
                                print(f"  ✗ Max retry sayısına ulaşıldı, None döndürülüyor")
                                return None
                    
                    return json_data
                except json.JSONDecodeError as json_err:
                    print(f"✗ Mevzuat JSON parse hatası: {json_err}")
                    print(f"   Response text (ilk 1000 karakter): {response_text[:1000]}")
                    return None
            elif response.status_code == 404:
                print(f"  ⚠ Mevzuat sayfa bulunamadı (404) - muhtemelen son sayfa")
                return None
            elif response.status_code == 429:
                # Rate limit - exponential backoff ile retry yap
                if retry_count < 5:
                    # Exponential backoff: 30s, 60s, 120s, 240s, 480s
                    wait_time = 30 * (2 ** retry_count)
                    print(f"  ⚠ Mevzuat rate limit (429) - {wait_time} saniye bekleniyor, tekrar deneniyor... ({retry_count + 1}/5)")
                    time.sleep(wait_time)
                    self.reset_session()
                    return self.get_mevzuat_search_results(query, page, page_size, retry_count=retry_count + 1)
                else:
                    print(f"  ✗ Mevzuat rate limit (429) - Max retry sayısına ulaşıldı")
                    return None
            elif response.status_code >= 500:
                # Diğer sunucu hataları - geçici hata, retry yap
                if retry_count < 3:
                    wait_time = (retry_count + 1) * 10
                    print(f"  ⚠ Mevzuat sunucu hatası ({response.status_code}) - {wait_time} saniye bekleniyor, tekrar deneniyor... ({retry_count + 1}/3)")
                    time.sleep(wait_time)
                    self.reset_session()
                    return self.get_mevzuat_search_results(query, page, page_size, retry_count=retry_count + 1)
                else:
                    print(f"  ✗ Mevzuat sunucu hatası ({response.status_code}) - Max retry sayısına ulaşıldı")
                    return None
            else:
                print(f"✗ Mevzuat sonuç alma hatası: {response.status_code}")
                # Diğer hatalar için de retry yap
                if retry_count < 2:
                    wait_time = (retry_count + 1) * 5
                    print(f"  ⏸️  {wait_time} saniye bekleniyor, tekrar deneniyor... ({retry_count + 1}/2)")
                    time.sleep(wait_time)
                    self.reset_session()
                    return self.get_mevzuat_search_results(query, page, page_size, retry_count=retry_count + 1)
                return None
        except requests.exceptions.Timeout as timeout_err:
            # Timeout hatası - retry yap
            if retry_count < 3:
                print(f"  ⚠ Mevzuat timeout hatası (sayfa {page}, timeout={timeout}s) - {retry_count + 1}/3 tekrar deneniyor...")
                time.sleep(2)
                return self.get_mevzuat_search_results(query, page, page_size, retry_count=retry_count + 1)
            else:
                print(f"✗ Mevzuat timeout hatası (sayfa {page}) - Max retry sayısına ulaşıldı")
                return None
        except requests.exceptions.ConnectionError as conn_err:
            # Bağlantı hatası - retry yap
            if retry_count < 2:
                print(f"  ⚠ Mevzuat bağlantı hatası (sayfa {page}) - {retry_count + 1}/2 tekrar deneniyor...")
                time.sleep(5)
                self.reset_session()
                return self.get_mevzuat_search_results(query, page, page_size, retry_count=retry_count + 1)
            else:
                print(f"✗ Mevzuat bağlantı hatası (sayfa {page}) - Max retry sayısına ulaşıldı")
                return None
        except Exception as e:
            error_msg = str(e).lower()
            # Timeout içeren diğer hatalar
            if "timeout" in error_msg and retry_count < 3:
                print(f"  ⚠ Mevzuat timeout hatası (sayfa {page}) - {retry_count + 1}/3 tekrar deneniyor...")
                time.sleep(2)
                return self.get_mevzuat_search_results(query, page, page_size, retry_count=retry_count + 1)
            
            print(f"✗ Mevzuat sonuç alma hatası: {e}")
            import traceback
            traceback.print_exc()
            return None
    
    def parse_mevzuat_results(self, json_response: Dict) -> Tuple[List[Dict], int, int]:
        """Mevzuat arama sonuçlarını parse et - bedesten.adalet.gov.tr Mevzuat JSON formatı"""
        results = []
        try:
            # None kontrolü
            if json_response is None:
                print("  ⚠ Mevzuat JSON response None, boş sonuç döndürülüyor")
                return [], 0, 0
            
            # Response formatı: {"data": {"mevzuatList": [...], "total": ..., "start": ...}}
            if not json_response or 'data' not in json_response:
                return [], 0, 0
            
            data = json_response.get('data', {})
            if data is None:
                print("  ⚠ Mevzuat data None, boş sonuç döndürülüyor")
                return [], 0, 0
            
            items = data.get('mevzuatList', [])
            
            for item in items:
                try:
                    # Mevzuat bilgilerini çıkar
                    mevzuat_id = item.get('mevzuatId', '') or item.get('id', '')
                    
                    # Boş ID kontrolü
                    if not mevzuat_id or not str(mevzuat_id).strip():
                        continue
                    
                    # Mevzuat bilgileri
                    mevzuat_adi = item.get('mevzuatAdi', '')
                    mevzuat_no = item.get('mevzuatNo', '')
                    mevzuat_tur = item.get('mevzuatTur', {})
                    mevzuat_tur_name = mevzuat_tur.get('name', '') if isinstance(mevzuat_tur, dict) else ''
                    mevzuat_tur_desc = mevzuat_tur.get('description', '') if isinstance(mevzuat_tur, dict) else ''
                    resmi_gazete_tarihi = item.get('resmiGazeteTarihi', '')
                    resmi_gazete_sayisi = item.get('resmiGazeteSayisi', '')
                    url = item.get('url', '')
                    
                    # Başlık oluştur
                    title = f"{mevzuat_adi}"
                    if mevzuat_tur_name:
                        title = f"[{mevzuat_tur_name}] {title}"
                    
                    # Abstract oluştur
                    abstract_parts = []
                    if mevzuat_no:
                        abstract_parts.append(f"Mevzuat No: {mevzuat_no}")
                    if mevzuat_tur_desc:
                        abstract_parts.append(f"Tür: {mevzuat_tur_desc}")
                    if resmi_gazete_tarihi:
                        abstract_parts.append(f"RG Tarihi: {resmi_gazete_tarihi}")
                    if resmi_gazete_sayisi:
                        abstract_parts.append(f"RG Sayısı: {resmi_gazete_sayisi}")
                    
                    abstract = " | ".join(abstract_parts) if abstract_parts else mevzuat_adi
                    
                    results.append({
                        'id': mevzuat_id,
                        'title': title,
                        'url': url,
                        'url_full': url,
                        'mevzuatAdi': mevzuat_adi,
                        'mevzuatNo': mevzuat_no,
                        'mevzuatTur': mevzuat_tur_name,
                        'mevzuatTurDesc': mevzuat_tur_desc,
                        'resmiGazeteTarihi': resmi_gazete_tarihi,
                        'resmiGazeteSayisi': resmi_gazete_sayisi,
                        'abstract': abstract,
                        'db_source': 'Mevzuat'
                    })
                except Exception as e:
                    print(f"  ⚠ Mevzuat parse hatası (item): {e}")
                    continue
            
            # Toplam kayıt sayısını döndür
            total = data.get('total', 0)
            start = data.get('start', 0)
            
            return results, total, len(results)
            
        except Exception as e:
            print(f"✗ Mevzuat parse hatası: {e}")
            import traceback
            traceback.print_exc()
            return [], 0, 0
    
    def get_mevzuat_madde_tree(self, mevzuat_id: str, retry_count: int = 0) -> Optional[Dict]:
        """Mevzuat madde ağacını al - bedesten.adalet.gov.tr Mevzuat formatı"""
        import json
        
        # Mevzuat madde ağacı endpoint'i
        url = f"{self.base_url}/mevzuat/mevzuatMaddeTree"
        
        # Payload hazırla
        payload = {
            "applicationName": "UyapMevzuat",
            "data": {
                "mevzuatId": mevzuat_id
            }
        }
        
        # Timeout süresini 60 saniye olarak sabitle
        timeout = 60
        
        try:
            # Mevzuat için özel headers
            headers = {
                "adaletapplicationname": "UyapMevzuat",
                "origin": "https://mevzuat.adalet.gov.tr",
                "referer": "https://mevzuat.adalet.gov.tr/",
                "content-type": "application/json; charset=utf-8"
            }
            
            response = self.session.post(url, json=payload, headers=headers, timeout=timeout)
            
            # Response içeriğini kontrol et
            content_encoding = response.headers.get('Content-Encoding', '').lower()
            
            if content_encoding == 'br' and BROTLI_AVAILABLE:
                try:
                    response_text = brotli.decompress(response.content).decode('utf-8')
                except Exception:
                    response_text = response.text
            else:
                response_text = response.text
            
            if response.status_code == 200:
                if not response_text or response_text.strip() == '':
                    return None
                
                try:
                    json_data = json.loads(response_text)
                    
                    if json_data is None:
                        if retry_count < 2:
                            wait_time = (retry_count + 1) * 5
                            time.sleep(wait_time)
                            self.reset_session()
                            return self.get_mevzuat_madde_tree(mevzuat_id, retry_count=retry_count + 1)
                        return None
                    
                    # Hata kontrolü
                    metadata = json_data.get('metadata', {})
                    fmt_type = metadata.get('FMTY', '')
                    
                    if fmt_type == 'ERROR':
                        if retry_count < 2:
                            wait_time = (retry_count + 1) * 5
                            time.sleep(wait_time)
                            self.reset_session()
                            return self.get_mevzuat_madde_tree(mevzuat_id, retry_count=retry_count + 1)
                        return None
                    
                    return json_data
                except json.JSONDecodeError:
                    return None
            else:
                if retry_count < 2:
                    wait_time = (retry_count + 1) * 5
                    time.sleep(wait_time)
                    self.reset_session()
                    return self.get_mevzuat_madde_tree(mevzuat_id, retry_count=retry_count + 1)
                return None
        except Exception as e:
            if retry_count < 2:
                time.sleep(2)
                return self.get_mevzuat_madde_tree(mevzuat_id, retry_count=retry_count + 1)
            return None
    
    def get_mevzuat_detail(self, mevzuat_id: str, retry_count: int = 0) -> Optional[Dict]:
        """Mevzuat detayını al - bedesten.adalet.gov.tr Mevzuat formatı (HTML içerik)"""
        import json
        import base64
        from bs4 import BeautifulSoup
        
        # Mevzuat detay endpoint'i
        url = f"{self.base_url}/mevzuat/getDocumentContent"
        
        # Payload hazırla
        payload = {
            "applicationName": "UyapMevzuat",
            "data": {
                "documentType": "MEVZUAT",
                "id": mevzuat_id
            }
        }
        
        # Timeout süresini 60 saniye olarak sabitle
        timeout = 60
        
        try:
            # Mevzuat için özel headers
            headers = {
                "adaletapplicationname": "UyapMevzuat",
                "origin": "https://mevzuat.adalet.gov.tr",
                "referer": "https://mevzuat.adalet.gov.tr/",
                "content-type": "application/json; charset=utf-8"
            }
            
            response = self.session.post(url, json=payload, headers=headers, timeout=timeout)
            
            # Response içeriğini kontrol et
            content_encoding = response.headers.get('Content-Encoding', '').lower()
            
            if content_encoding == 'br' and BROTLI_AVAILABLE:
                try:
                    response_text = brotli.decompress(response.content).decode('utf-8')
                except Exception:
                    response_text = response.text
            else:
                response_text = response.text
            
            if response.status_code == 200:
                if not response_text or response_text.strip() == '':
                    return None
                
                try:
                    json_data = json.loads(response_text)
                    
                    if json_data is None:
                        if retry_count < 2:
                            wait_time = (retry_count + 1) * 5
                            time.sleep(wait_time)
                            self.reset_session()
                            return self.get_mevzuat_detail(mevzuat_id, retry_count=retry_count + 1)
                        return None
                    
                    # Hata kontrolü
                    metadata = json_data.get('metadata', {})
                    fmt_type = metadata.get('FMTY', '')
                    
                    if fmt_type == 'ERROR':
                        if retry_count < 2:
                            wait_time = (retry_count + 1) * 5
                            time.sleep(wait_time)
                            self.reset_session()
                            return self.get_mevzuat_detail(mevzuat_id, retry_count=retry_count + 1)
                        return None
                    
                    # HTML içeriği al
                    data = json_data.get('data', {})
                    if not data:
                        return None
                    
                    content_base64 = data.get('content', '')
                    if not content_base64:
                        return None
                    
                    # Base64 decode
                    try:
                        content_html = base64.b64decode(content_base64).decode('utf-8')
                    except Exception:
                        # Base64 decode başarısız, direkt kullan
                        content_html = content_base64
                    
                    # HTML'den metin çıkar
                    try:
                        soup = BeautifulSoup(content_html, 'html.parser')
                        content_text = soup.get_text(separator=' ', strip=True)
                        # Fazla boşlukları temizle
                        content_text = ' '.join(content_text.split())
                    except Exception:
                        # HTML parse başarısız, direkt kullan
                        content_text = content_html
                    
                    return {
                        'content': content_text,
                        'content_html': content_html,
                        'mimeType': data.get('mimeType', 'text/html'),
                        'version': data.get('version', 1)
                    }
                except json.JSONDecodeError:
                    return None
            else:
                if retry_count < 2:
                    wait_time = (retry_count + 1) * 5
                    time.sleep(wait_time)
                    self.reset_session()
                    return self.get_mevzuat_detail(mevzuat_id, retry_count=retry_count + 1)
                return None
        except Exception as e:
            if retry_count < 2:
                time.sleep(2)
                return self.get_mevzuat_detail(mevzuat_id, retry_count=retry_count + 1)
            return None
    
    # ========== Karar İndirme ==========
    
    def get_decision_detail(self, url: str, retry_count: int = 0) -> Optional[Dict]:
        """Karar detayını al - bedesten.adalet.gov.tr Yargıtay formatı"""
        import json
        start_time = time.time()
        
        try:
            # URL'den document ID'sini çıkar
            # Format: https://bedesten.adalet.gov.tr/emsal-karar/getDocumentContent?documentId={documentId}
            # veya https://bedesten.adalet.gov.tr/emsal-karar/getDocument?documentId={documentId}
            # veya sadece documentId parametresi veya sadece ID
            document_id = url
            
            # Önce documentId parametresini kontrol et
            if 'documentId=' in url:
                document_id = url.split('documentId=')[-1].split('&')[0].split('?')[0]
            # Sonra id parametresini kontrol et
            elif 'id=' in url:
                document_id = url.split('id=')[-1].split('&')[0].split('?')[0]
            # Eğer URL değilse ve sadece ID ise direkt kullan
            elif '/' not in url and url.strip():
                document_id = url.strip()
            # URL'den son segment'i al
            elif '/' in url:
                document_id = url.rstrip('/').split('/')[-1].split('?')[0].split('&')[0]
            
            # Boş ID kontrolü
            if not document_id or not str(document_id).strip():
                print(f"  ⚠ Document ID çıkarılamadı: {url[:100]}")
                return None
            
            # Karar detay endpoint'i: POST /emsal-karar/getDocumentContent
            detail_url = f"{self.base_url}/emsal-karar/getDocumentContent"
            
            # Payload
            payload = {
                "applicationName": "UyapMevzuat",
                "data": {
                    "documentId": document_id
                }
            }
            
            # POST isteği gönder - timeout hatası yakalama ile
            try:
                # İstekler arası minimum bekleme (rate limit'i önlemek için)
                self.wait_before_request()
                response = self.session.post(detail_url, json=payload, timeout=60)
            except requests.exceptions.Timeout as timeout_err:
                # Timeout hatası - retry yap
                if retry_count < 3:  # Max 3 retry
                    wait_time = (retry_count + 1) * 10  # 10s, 20s, 30s
                    print(f"  ⚠ Timeout hatası (ID: {document_id}, timeout=60s) - {wait_time} saniye bekleniyor, tekrar deneniyor... ({retry_count + 1}/3)")
                    time.sleep(wait_time)
                    self.reset_session()
                    return self.get_decision_detail(url, retry_count=retry_count + 1)
                else:
                    print(f"  ✗ Timeout hatası (ID: {document_id}) - Max retry sayısına ulaşıldı")
                    return None
            except requests.exceptions.ConnectionError as conn_err:
                # Bağlantı hatası - retry yap
                if retry_count < 2:  # Max 2 retry
                    wait_time = (retry_count + 1) * 5  # 5s, 10s
                    print(f"  ⚠ Bağlantı hatası (ID: {document_id}) - {wait_time} saniye bekleniyor, tekrar deneniyor... ({retry_count + 1}/2)")
                    time.sleep(wait_time)
                    self.reset_session()
                    return self.get_decision_detail(url, retry_count=retry_count + 1)
                else:
                    print(f"  ✗ Bağlantı hatası (ID: {document_id}) - Max retry sayısına ulaşıldı")
                    return None
            
            # Brotli decode kontrolü
            content_encoding = response.headers.get('Content-Encoding', '').lower()
            
            if content_encoding == 'br' and BROTLI_AVAILABLE:
                try:
                    response_text = brotli.decompress(response.content).decode('utf-8')
                except Exception:
                    # Brotli decode başarısız, response.text'e geç (normal fallback)
                    response_text = response.text
            else:
                response_text = response.text
            
            if response.status_code == 429:
                # Too Many Requests - Rate limit hatası, tüm worker'ları durdur ve 2 saniye bekle
                with self.rate_limit_lock:
                    self.rate_limit_detected = True
                
                print(f"  ⚠ Rate limit (429) algılandı - Tüm worker'lar durduruluyor, 2 saniye bekleniyor...")
                print(f"   URL: {url[:100]}...")
                print(f"   Document ID: {document_id}")
                time.sleep(2)  # 2 saniye bekle
                
                # Rate limit flag'ini temizle (retry için)
                with self.rate_limit_lock:
                    self.rate_limit_detected = False
                
                self.reset_session()
                
                # Retry yap
                if retry_count < 5:
                    return self.get_decision_detail(url, retry_count=retry_count + 1)
                else:
                    print(f"  ✗ Rate limit (429) - Max retry sayısına ulaşıldı")
                    return None
            elif response.status_code == 503:
                # Service Unavailable - geçici hata, retry yap
                if retry_count < 5:  # 503 için daha fazla retry
                    wait_time = (retry_count + 1) * 10  # 10s, 20s, 30s, 40s, 50s
                    print(f"  ⚠ Service Unavailable (503) - {wait_time} saniye bekleniyor, tekrar deneniyor... ({retry_count + 1}/5)")
                    print(f"   URL: {url[:100]}...")
                    time.sleep(wait_time)
                    self.reset_session()
                    return self.get_decision_detail(url, retry_count=retry_count + 1)
                else:
                    print(f"  ✗ Service Unavailable (503) - Max retry sayısına ulaşıldı")
                    print(f"   URL: {url[:100]}...")
                    return None
            elif response.status_code >= 500:
                # Diğer sunucu hataları (500, 502, 504, vb.) - geçici hata, retry yap
                if retry_count < 3:
                    wait_time = (retry_count + 1) * 10  # 10s, 20s, 30s
                    print(f"  ⚠ Sunucu hatası ({response.status_code}) - {wait_time} saniye bekleniyor, tekrar deneniyor... ({retry_count + 1}/3)")
                    print(f"   URL: {url[:100]}...")
                    time.sleep(wait_time)
                    self.reset_session()
                    return self.get_decision_detail(url, retry_count=retry_count + 1)
                else:
                    print(f"  ✗ Sunucu hatası ({response.status_code}) - Max retry sayısına ulaşıldı")
                    print(f"   URL: {url[:100]}...")
                    return None
            elif response.status_code == 200:
                try:
                    # JSON response parse et - bedesten.adalet.gov.tr sadece JSON döndürüyor
                    json_data = json.loads(response_text)
                    
                    # Metadata'dan hata kontrolü yap
                    metadata = json_data.get('metadata', {})
                    fmt_type = metadata.get('FMTY', '')
                    fmc = metadata.get('FMC', '')
                    fmte = metadata.get('FMTE', '')
                    
                    # Captcha hatası kontrolü
                    if fmt_type == 'ERROR' and 'DisplayCaptcha' in str(fmte):
                        self.captcha_count += 1
                        self.last_captcha_time = time.time()
                        
                        max_captcha_retries = 10  # Captcha için maksimum deneme sayısı
                        if retry_count >= max_captcha_retries:
                            print(f"  ⚠ Captcha hatası (ID: {document_id}) - {max_captcha_retries} kez denendi, karar atlanıyor...")
                            return {'skipped': True, 'karar_id': document_id, 'url': url}
                        
                        print(f"  ⚠ Captcha hatası (ID: {document_id}) - Toplam: {self.captcha_count} [Deneme {retry_count + 1}/{max_captcha_retries}]")
                        print(f"  ⏸️  10 saniye bekleniyor (bekleyen kararlar kaydediliyor), sonra tekrar denenecek...")
                        self.wait_with_save(10)
                        
                        # Session'ı yeniden başlat (yeni cookie al)
                        self.reset_session()
                        
                        print(f"  🔄 Tekrar deneniyor (ID: {document_id})...")
                        return self.get_decision_detail(url, retry_count=retry_count + 1)
                    
                    # Genel hata kontrolü
                    if fmt_type == 'ERROR':
                        print(f"  ⚠ Sunucu hatası (ID: {document_id}): {fmc}")
                        if fmte:
                            print(f"   Mesaj: {fmte[:100]}")
                        return None
                    
                    # Response formatı (Yargıtay): {"data": {"content": "base64_encoded_html", "mimeType": "text/html", "version": 1}, "metadata": {...}}
                    # data alanı bir dict ve içinde base64 encoded HTML içerir
                    import base64
                    
                    data_obj = json_data.get('data', {})
                    if isinstance(data_obj, dict):
                        # Base64 encoded content
                        encoded_content = data_obj.get('content', '')
                        if not encoded_content:
                            print(f"  ✗ Karar içeriği boş (ID: {document_id})")
                            print(f"   JSON Response Keys: {list(json_data.keys()) if isinstance(json_data, dict) else 'Not a dict'}")
                            print(f"   Data keys: {list(data_obj.keys()) if isinstance(data_obj, dict) else 'Not a dict'}")
                            return None
                        
                        try:
                            # Base64 decode
                            html_content = base64.b64decode(encoded_content).decode('utf-8')
                        except Exception as decode_error:
                            print(f"  ✗ Base64 decode hatası (ID: {document_id}): {decode_error}")
                            return None
                    elif isinstance(data_obj, str):
                        # Direkt HTML string (eski format - geriye dönük uyumluluk)
                        html_content = data_obj
                    else:
                        print(f"  ✗ Beklenmeyen data formatı (ID: {document_id})")
                        print(f"   Data type: {type(data_obj)}")
                        print(f"   Data: {str(data_obj)[:200]}")
                        return None
                    
                    if not html_content or not html_content.strip():
                        print(f"  ✗ Karar içeriği boş (ID: {document_id})")
                        return None
                            
                    # HTML içeriğini parse et
                    soup = BeautifulSoup(html_content, 'html.parser')
                    
                    # Başlık çıkar (HTML'den) - Yargıtay formatı
                    title = ""
                    title_tag = soup.find('title')
                    if title_tag:
                        title = title_tag.get_text(strip=True)
                    
                    # Eğer title yoksa, body içindeki ilk başlığı al - Yargıtay formatı
                    if not title:
                        body = soup.find('body')
                        if body:
                            # Yargıtay karar formatı: T.C. YARGITAY [DAİRE] ESAS NO: [NO] KARAR NO: [NO]
                            # Font tag'lerinden veya diğer elementlerden başlık çıkar
                            fonts = body.find_all('font')
                            for font in fonts:
                                text = font.get_text(strip=True)
                                # Yargıtay karar başlığı için "YARGITAY" veya "KARAR" veya "ESAS NO" kontrolü
                                if 'YARGITAY' in text or 'KARAR' in text or 'ESAS NO' in text:
                                    # İlk satırları başlık olarak al (mahkeme adı, esas no, karar no)
                                    lines = text.split('\n')
                                    title_parts = []
                                    for line in lines[:10]:  # İlk 10 satırı kontrol et
                                        line_stripped = line.strip()
                                        if line_stripped and (
                                            'YARGITAY' in line_stripped or
                                            'ESAS NO' in line_stripped or
                                            'KARAR NO' in line_stripped or
                                            line_stripped.startswith('T.C.')
                                        ):
                                            title_parts.append(line_stripped)
                                            if len(title_parts) >= 3:  # Mahkeme, Esas No, Karar No yeterli
                                                break
                                    if title_parts:
                                        title = ' - '.join(title_parts)[:300]  # Maksimum 300 karakter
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
                    metadata['id'] = document_id
                    
                    result = {
                        'title': title or f"Karar {document_id}",
                        'url': url,
                        'content': content,
                        'content_html': html_content,  # HTML içeriğini de ekle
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
        URL'den mahkeme türü ve mahkeme adını çıkar - karararama.yargitay.gov.tr formatı
        Returns: (court_type, court_name) veya (None, None)
        """
        if not url:
            return (None, None)
        
        # Base URL'i çıkar
        base_url = f"{self.base_url}/"
        if url.startswith(base_url):
            relative_path = url[len(base_url):]
        else:
            relative_path = url
        
        # Karar detay URL'sinden mahkeme bilgisi çıkarılamaz
        # Bunun yerine parse_results'tan gelen 'daire' bilgisini kullanacağız
        # Şimdilik varsayılan değerler - İstinaf formatı
        court_type = 'istinaf'
        court_name = 'unknown'
        
        return (court_type, court_name)
    
    def fetch_mahkeme_listesi(self, retry_count: int = 0) -> List[str]:
        """/emsal-karar/getBirimler endpoint'inden Yargıtay birimlerini çekip daire (mahkeme) isimlerini parse et"""
        import sys
        max_retries = 5  # Maksimum 5 deneme
        
        try:
            if retry_count == 0:
                print("  📋 Mahkeme birimleri listesi alınıyor...")
            else:
                print(f"  📋 Mahkeme birimleri listesi tekrar alınıyor (Deneme {retry_count + 1}/{max_retries})...")
            sys.stdout.flush()
            
            # /emsal-karar/getBirimler endpoint'ine POST isteği gönder
            url = f"{self.base_url}/emsal-karar/getBirimler"
            
            # Payload
            payload = {
                "data": {
                    "itemType": "YARGITAYKARARI"
                },
                "applicationName": "UyapMevzuat"
            }
            
            # İstekler arası minimum bekleme (rate limit'i önlemek için)
            self.wait_before_request()
            response = self.session.post(url, json=payload, timeout=60)
            
            # Brotli decode kontrolü
            content_encoding = response.headers.get('Content-Encoding', '').lower()
            if content_encoding == 'br' and BROTLI_AVAILABLE:
                try:
                    json_content = brotli.decompress(response.content).decode('utf-8')
                except Exception:
                    json_content = response.text
            else:
                json_content = response.text
            
            # Önce JSON response'u parse et (status code'a bakmadan)
            # Çünkü hata uyarısı olsa bile data içinde daire listesi olabilir
            try:
                response_data = json.loads(json_content)
            except json.JSONDecodeError as e:
                print(f"  ⚠ JSON parse hatası: {e}")
                if retry_count < max_retries:
                    wait_time = (retry_count + 1) * 15  # 15s, 30s, 45s, 60s, 75s
                    print(f"  ⏸️  {wait_time} saniye bekleniyor, tekrar deneniyor ({retry_count + 1}/{max_retries})...")
                    time.sleep(wait_time)
                    self.reset_session()
                    return self.fetch_mahkeme_listesi(retry_count=retry_count + 1)
                return []
            
            # Response'dan daire (mahkeme) isimlerini çıkar
            # ÖNEMLİ: Status code'a bakmadan önce data'yı kontrol et
            # Çünkü hata uyarısı olsa bile data içinde daire listesi olabilir
            mahkeme_listesi = []
            if 'data' in response_data and isinstance(response_data['data'], list):
                for birim in response_data['data']:
                    if 'daire' in birim and birim['daire']:
                        daire_name = birim['daire'].strip()
                        if daire_name:  # Boş değerleri atla
                            mahkeme_listesi.append(daire_name)
                
                if mahkeme_listesi:
                    # Data bulundu, status code'a bakmadan devam et
                    if response.status_code != 200:
                        print(f"  ⚠ /emsal-karar/getBirimler endpoint hatası: {response.status_code} (ancak daire listesi yüklendi)")
                    print(f"  ✅ {len(mahkeme_listesi)} adet Yargıtay birimi bulundu")
                    sys.stdout.flush()
                    return mahkeme_listesi
                else:
                    print(f"  ⚠ Response bulundu ama daire bilgisi bulunamadı")
                    sys.stdout.flush()
            else:
                print(f"  ⚠ Response'da 'data' anahtarı bulunamadı veya liste değil")
                sys.stdout.flush()
            
            # Data bulunamadı veya boş - şimdi status code'a bak
            if response.status_code != 200:
                print(f"  ⚠ /emsal-karar/getBirimler endpoint hatası: {response.status_code}")
                if retry_count < max_retries:
                    wait_time = (retry_count + 1) * 15  # 15s, 30s, 45s, 60s, 75s
                    print(f"  ⏸️  {wait_time} saniye bekleniyor, tekrar deneniyor ({retry_count + 1}/{max_retries})...")
                    time.sleep(wait_time)
                    self.reset_session()
                    return self.fetch_mahkeme_listesi(retry_count=retry_count + 1)
                return []
            
            # Daire bulunamadı veya boş liste - tekrar dene
            if retry_count < max_retries:
                wait_time = (retry_count + 1) * 15  # 15s, 30s, 45s, 60s, 75s
                print(f"  ⏸️  {wait_time} saniye bekleniyor, tekrar deneniyor ({retry_count + 1}/{max_retries})...")
                time.sleep(wait_time)
                self.reset_session()
                return self.fetch_mahkeme_listesi(retry_count=retry_count + 1)
            
            return mahkeme_listesi
            
        except Exception as e:
            print(f"  ✗ Mahkeme birimleri listesi alınamadı: {e}")
            if retry_count < max_retries:
                wait_time = (retry_count + 1) * 15  # 15s, 30s, 45s, 60s, 75s
                print(f"  ⏸️  {wait_time} saniye bekleniyor, tekrar deneniyor ({retry_count + 1}/{max_retries})...")
                time.sleep(wait_time)
                self.reset_session()
                return self.fetch_mahkeme_listesi(retry_count=retry_count + 1)
            import traceback
            traceback.print_exc()
            return []
    
    def get_db_path(self, decision_data: Dict) -> str:
        """Metadata'dan veritabanı path'i oluştur - Yargıtay formatı"""
        metadata = decision_data.get('metadata', {})
        daire = metadata.get('daire', '') or decision_data.get('daire', '')
        
        # Yargıtay için sadece daire bilgisi var (şehir yok)
        # db_base_path zaten 'C:\Users\HP\Desktop\adalet\Yargıtay' içeriyor
        folder_part = 'unknown'
        
        if daire:
            # Daire adını temizle ve kullan
            # Örnek: "3. Hukuk Dairesi", "Ceza Genel Kurulu", "Büyük Genel Kurulu"
            folder_part = daire.strip()
        
        # Veritabanı path: C:\Users\HP\Desktop\adalet\Yargıtay\{Daire}\decisions.db
        # db_base_path zaten 'C:\Users\HP\Desktop\adalet\Yargıtay' içeriyor
        part_clean = re.sub(r'[<>:"/\\|?*]', '_', folder_part)
        db_path = Path(self.db_base_path) / part_clean / 'decisions.db'
        
        return str(db_path)
    
    def get_temp_db_path(self, db_path: str) -> Path:
        """Veritabanı path'inden lokal dosya path'i oluştur"""
        # Veritabanı path'ini lokal dosya path'ine çevir
        # db_path formatı: C:\Users\HP\Desktop\adalet\Yargıtay\{Daire}\decisions.db
        # Direkt path olarak kullan
        db_path_obj = Path(db_path)
        # Klasörü oluştur
        db_path_obj.parent.mkdir(parents=True, exist_ok=True)
        return db_path_obj
    
    def get_cache_db_path(self, db_path: str) -> Path:
        """pCloud sync klasöründen kaçınmak için cache klasöründe veritabanı path'i oluştur"""
        import tempfile
        import hashlib
        
        # Temp klasörü (pCloud sync dışında)
        cache_base = Path(tempfile.gettempdir()) / "adalet_cache"
        cache_base.mkdir(parents=True, exist_ok=True)
        
        # db_path'ten hash oluştur (klasör yapısını koru)
        # Örnek: C:\Users\HP\Desktop\adalet\Yargıtay\3. Hukuk Dairesi\decisions.db
        # -> adalet_cache\Yargıtay\3. Hukuk Dairesi\decisions.db
        db_path_obj = Path(db_path)
        # C:\Users\HP\Desktop\adalet\Yargıtay\... kısmını çıkar, sadece Yargıtay\... kısmını al
        relative_parts = db_path_obj.parts
        # C:\Users\HP\Desktop\adalet\Yargıtay\{Daire}\decisions.db -> Yargıtay\{Daire}\decisions.db
        if len(relative_parts) >= 3 and 'Yargıtay' in relative_parts:
            yargitay_index = relative_parts.index('Yargıtay')
            cache_path = cache_base / Path(*relative_parts[yargitay_index:])
        else:
            # Fallback: hash kullan
            path_hash = hashlib.md5(db_path.encode()).hexdigest()[:8]
            cache_path = cache_base / f"{path_hash}_{db_path_obj.name}"
        
        cache_path.parent.mkdir(parents=True, exist_ok=True)
        return cache_path
    
    def get_db_connection(self, db_path: str):
        """Lokal veritabanına bağlan ve bağlantı döndür"""
        # Bağlantı cache kontrolü (veritabanı path'e göre)
        if db_path in self.db_connections:
            try:
                # Hızlı test
                self.db_connections[db_path].execute("SELECT 1")
                return self.db_connections[db_path], self.db_locks[db_path]
            except:
                # Bozuk, cache'den çıkar
                try:
                    self.db_connections[db_path].close()
                except:
                    pass
                del self.db_connections[db_path]
                if db_path in self.db_locks:
                    del self.db_locks[db_path]
        
        # Dosya cache kontrolü (TTL ile)
        # Eğer dosya corrupted_db_files listesindeyse, önce bağlantıyı dene
        # Eğer bağlantı başarılı olursa (dosya gerçekten bozuk değilse), listeden çıkar
        was_in_corrupted_list = db_path in self.corrupted_db_files
        
        if was_in_corrupted_list:
            # Bozuk dosya listesinde, cache'i temizle ve log ekle
            temp_path = self.get_temp_db_path(db_path)
            # Cache'den çıkar
            if db_path in self.db_file_cache:
                del self.db_file_cache[db_path]
            
            # Sadece log ekle
            if temp_path.exists():
                with self.print_lock:
                    print(f"  ⚠ Bozuk veritabanı tespit edildi ve atlandı: {temp_path.name}")
                    print(f"  ℹ️  Dosya silinmedi, manuel yedek yükleme bekleniyor")
            else:
                with self.print_lock:
                    print(f"  ⚠ Bozuk veritabanı dosyası bulunamadı: {temp_path.name}")
                    print(f"  ℹ️  Manuel yedek yükleme bekleniyor")
            
            # Direkt lokal dosyayı kullan
            temp_path = self.get_temp_db_path(db_path)
        else:
            temp_path = self.get_temp_db_path(db_path)
            current_time = time.time()
            
            if db_path in self.db_file_cache:
                cached_path, cached_time = self.db_file_cache[db_path]
                # Cache geçerli mi kontrol et (TTL içinde ve dosya var mı)
                if cached_path.exists() and (current_time - cached_time) < self.db_cache_ttl:
                    # Cache geçerli, kullan
                    temp_path = cached_path
                else:
                    # Cache geçersiz, lokal dosya path'ini al
                    temp_path = self.get_temp_db_path(db_path)
                    self.db_file_cache[db_path] = (temp_path, current_time)
            else:
                # Cache yok, lokal dosya path'ini al
                temp_path = self.get_temp_db_path(db_path)
                if temp_path.exists():
                    self.db_file_cache[db_path] = (temp_path, current_time)
                else:
                    self.db_file_cache[db_path] = (temp_path, current_time)
        
        # Bağlantı oluştur
        try:
            # Eğer dosya yoksa, SQLite otomatik olarak yeni dosya oluşturur
            file_existed_before_connect = temp_path.exists()
            conn = sqlite3.connect(str(temp_path), check_same_thread=False)
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("PRAGMA synchronous=NORMAL")
            self._create_tables(conn)
            
            # Bağlantı başarılı oldu, eğer dosya corrupted_db_files listesindeyse çıkar
            if was_in_corrupted_list and db_path in self.corrupted_db_files:
                self.corrupted_db_files.remove(db_path)
                with self.print_lock:
                    print(f"  ✅ Bağlantı başarılı, dosya bozuk dosya listesinden çıkarıldı (dosya gerçekten bozuk değilmiş)")
            
        except sqlite3.DatabaseError as db_error:
            error_msg = str(db_error).lower()
            is_malformed = ("database disk image is malformed" in error_msg or 
                           "malformed" in error_msg)
            
            if is_malformed:
                # Bozuk veritabanı tespit edildi - yedekten onar
                if db_path not in self.corrupted_db_files:
                    self.corrupted_db_files.append(db_path)
                    with self.print_lock:
                        print(f"  ⚠ Bozuk veritabanı tespit edildi: {db_path}")
                
                # Cache'den çıkar
                if db_path in self.db_file_cache:
                    del self.db_file_cache[db_path]
                
                # Bozuk veritabanı tespit edildi - sadece log ekle ve hata döndür
                with self.print_lock:
                    print(f"  ⚠ Bozuk veritabanı tespit edildi ve atlandı: {db_path}")
                    print(f"  ℹ️  Dosya silinmedi, manuel yedek yükleme bekleniyor")
                # Bozuk dosya için bağlantı oluşturma, sadece hata döndür
                raise sqlite3.DatabaseError("Bozuk veritabanı tespit edildi ve atlandı - manuel yedek yükleme gerekli")
            else:
                # Diğer veritabanı hataları
                raise
        
        # Cache'e ekle
        self.db_connections[db_path] = conn
        self.db_locks[db_path] = threading.Lock()
        
        return conn, self.db_locks[db_path]
    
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
        """URL'nin veritabanında olup olmadığını kontrol et (sadece cache kullanır - hızlı)"""
        if not url:
            return False
        
        # URL'yi temizle (base URL'i çıkar)
        base_url = f"{self.base_url}/"
        if url.startswith(base_url):
            url = url[len(base_url):]
        
        # db_path'i belirle
        db_path = None
        if decision_data:
            try:
                db_path = self.get_db_path(decision_data)
            except:
                return False
        elif result_dict:
            try:
                daire = result_dict.get('daire', '')
                if not daire:
                    return False
                temp_decision_data = {'metadata': {'daire': daire}}
                db_path = self.get_db_path(temp_decision_data)
            except:
                return False
        else:
            # decision_data ve result_dict yoksa kontrol edemeyiz
            return False
        
        # Önce cache kontrolü (thread-safe) - bu dosya için cache var mı?
        with self.url_cache_lock:
            if db_path in self.url_cache and url in self.url_cache[db_path]:
                return self.url_cache[db_path][url]
        
        # Cache'de yok - veritabanından kontrol et (cache yüklenmemiş olabilir)
        try:
            conn, lock = self.get_db_connection(db_path)
            with lock:
                cursor = conn.cursor()
                cursor.execute("SELECT id FROM decisions WHERE url = ?", (url,))
                exists = cursor.fetchone() is not None
                
                # Cache'e ekle (sonraki kontroller için)
                with self.url_cache_lock:
                    if db_path not in self.url_cache:
                        self.url_cache[db_path] = {}
                    self.url_cache[db_path][url] = exists
                
                return exists
        except Exception as e:
            # Veritabanı kontrolü başarısız - False döndür
            with self.print_lock:
                print(f"  ⚠ URL kontrol hatası ({db_path}): {e}")
            return False
    
    def check_urls_in_db_batch(self, urls: List[str], db_path: str) -> Dict[str, bool]:
        """Birden fazla URL'yi tek sorguda kontrol et (batch kontrol - hızlı, timeout ile)"""
        if not urls or not db_path:
            return {}
        
        results = {}
        try:
            # pCloud sync klasöründen kaçınmak için cache klasöründe çalış
            cache_db_path = self.get_cache_db_path(db_path)
            original_db_path = Path(db_path)
            
            # Eğer cache dosyası yoksa veya eskiyse, orijinal dosyayı cache'e kopyala
            if not cache_db_path.exists() or (original_db_path.exists() and original_db_path.stat().st_mtime > cache_db_path.stat().st_mtime):
                try:
                    if original_db_path.exists():
                        import shutil
                        shutil.copy2(original_db_path, cache_db_path)
                except Exception as e:
                    # Kopyalama başarısız, orijinal dosyayı kullan
                    cache_db_path = original_db_path
            
            # Cache dosyasından bağlantı al
            import sqlite3
            conn = sqlite3.connect(str(cache_db_path), check_same_thread=False, timeout=3.0)
            
            try:
                cursor = conn.cursor()
                # SQLite timeout ayarla (3 saniye) - bu lock bekleme süresini kontrol eder
                cursor.execute("PRAGMA busy_timeout = 3000")
                
                # Base URL'i çıkar
                base_url = f"{self.base_url}/"
                clean_urls = []
                
                for url in urls:
                    clean_url = url[len(base_url):] if url.startswith(base_url) else url
                    clean_urls.append(clean_url)
                
                if not clean_urls:
                    return {}
                
                # Batch kontrol: IN clause kullan
                # Eğer çok fazla URL varsa, batch'lere böl (SQLite'ın limit'i için)
                max_batch_size = 100  # SQLite'ın IN clause limit'i genelde 1000, ama güvenli olması için 100
                if len(clean_urls) > max_batch_size:
                    # Büyük listeleri batch'lere böl
                    all_existing_urls = set()
                    for i in range(0, len(clean_urls), max_batch_size):
                        batch = clean_urls[i:i + max_batch_size]
                        placeholders = ','.join(['?'] * len(batch))
                        cursor.execute(f"SELECT url FROM decisions WHERE url IN ({placeholders})", batch)
                        batch_existing = {row[0] for row in cursor.fetchall()}
                        all_existing_urls.update(batch_existing)
                    existing_urls = all_existing_urls
                else:
                    placeholders = ','.join(['?'] * len(clean_urls))
                    cursor.execute(f"SELECT url FROM decisions WHERE url IN ({placeholders})", clean_urls)
                    existing_urls = {row[0] for row in cursor.fetchall()}
                
                # Sonuçları döndür (original URL'ler için)
                for original_url in urls:
                    clean_url = original_url[len(base_url):] if original_url.startswith(base_url) else original_url
                    results[original_url] = clean_url in existing_urls
            finally:
                conn.close()
                    
        except KeyboardInterrupt:
            # Ctrl+C durumunda hepsini False döndür ve exception'ı yukarı fırlat
            for url in urls:
                results[url] = False
            raise
        except Exception as e:
            # Hata durumunda hepsini False döndür (indirilecek)
            with self.print_lock:
                print(f"  ⚠ Batch URL kontrol hatası ({db_path}): {e}")
            for url in urls:
                results[url] = False
        
        return results
    
    def load_url_cache_for_db_path(self, db_path: str) -> int:
        """Belirli bir veritabanı için lokal veritabanından tüm URL'leri çek ve cache'e yükle"""
        if not db_path:
            return 0
        
        try:
            # Lokal veritabanına bağlan
            conn, lock = self.get_db_connection(db_path)
            
            url_count = 0
            with lock:
                cursor = conn.cursor()
                # Tüm URL'leri çek
                cursor.execute("SELECT url FROM decisions")
                rows = cursor.fetchall()
                
                # URL'leri cache'e ekle
                with self.url_cache_lock:
                    if db_path not in self.url_cache:
                        self.url_cache[db_path] = {}
                    
                    base_url = f"{self.base_url}/"
                    for row in rows:
                        if row and row[0]:
                            url = row[0]
                            # Base URL'i çıkar
                            if url.startswith(base_url):
                                url = url[len(base_url):]
                            self.url_cache[db_path][url] = True
                            url_count += 1
            
            with self.print_lock:
                print(f"  ✅ URL cache yüklendi: {db_path} ({url_count} URL)")
            return url_count
            
        except Exception as e:
            with self.print_lock:
                print(f"  ⚠ URL cache yükleme hatası ({db_path}): {e}")
            return 0
    
    def get_decision_from_db(self, url: str, decision_data: Optional[Dict] = None) -> Optional[Dict]:
        """pCloud'daki veritabanından kararı oku"""
        if not url:
            return None
        
        try:
            # URL'yi temizle (base URL'i çıkar)
            base_url = f"{self.base_url}/"
            if url.startswith(base_url):
                url = url[len(base_url):]
            
            # decision_data varsa, sadece ilgili veritabanını kontrol et
            if decision_data:
                try:
                    db_path = self.get_db_path(decision_data)
                    conn, lock = self.get_db_connection(db_path)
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
            
            # decision_data yoksa, tüm veritabanlarını kontrol et (lokal dosyalardan)
            # Bu işlem yavaş olabilir, bu yüzden sadece gerekli durumlarda kullanılmalı
            # Lokal veritabanı listesi - şimdilik boş (gerekirse eklenebilir)
            db_paths = []
            for db_path in db_paths:
                try:
                    conn, lock = self.get_db_connection(db_path)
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
        base_url = f"{self.base_url}/"
        if check_url.startswith(base_url):
            check_url = check_url[len(base_url):]
        
        db_path = None
        temp_path = None
        content = None
        
        try:
            # İçerik kontrolü
            content = decision_data.get('content', '')
            if not content or content == "İçerik alınamadı" or len(content.strip()) < 100:
                with self.print_lock:
                    print(f"  ⚠ İçerik geçersiz, kaydedilmedi: {decision_data.get('url', '')[:80]}...")
                return False
            
            # Veritabanı path'i oluştur
            db_path = self.get_db_path(decision_data)
            
            # Lokal veritabanına bağlan veya yeni oluştur
            conn, lock = self.get_db_connection(db_path)
            temp_path = self.get_temp_db_path(db_path)
            
            with lock:  # Thread-safe yazma
                cursor = conn.cursor()
                
                # URL zaten varsa atla
                cursor.execute("SELECT id FROM decisions WHERE url = ?", (check_url,))
                if cursor.fetchone():
                    # Cache'e kaydet (True) - bu dosya için
                    with self.url_cache_lock:
                        if db_path not in self.url_cache:
                            self.url_cache[db_path] = {}
                        self.url_cache[db_path][check_url] = True
                    # Zaten mevcut - yedekleme sayacını artırma (sadece yeni kayıtlarda artırılacak)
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
                    # Bozulmayı önlemek için WAL checkpoint yap (her commit sonrası)
                    try:
                        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
                    except:
                        pass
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
                        # Başarılı kayıt logu
                        title = decision_data.get('title', '')[:60] if decision_data.get('title') else 'İsimsiz karar'
                        with self.print_lock:
                            print(f"  ✅ Karar kaydedildi: {title}...")
                        
                        # Cache'e kaydet (True) - bu dosya için
                        with self.url_cache_lock:
                            if db_path not in self.url_cache:
                                self.url_cache[db_path] = {}
                            self.url_cache[db_path][check_url] = True
                        
                        # Başarılı kayıt sonrası retry sayacını sıfırla
                        if db_path in self.db_retry_count:
                            self.db_retry_count[db_path] = 0
                        
                        # Yedekleme kontrolü - her 10000 kararda bir
                        with self.backup_lock:
                            if db_path not in self.save_count:
                                self.save_count[db_path] = 0
                            self.save_count[db_path] += 1
                            
                            if self.save_count[db_path] % self.backup_interval == 0:
                                # Yedekleme zamanı
                                with self.print_lock:
                                    db_name = db_path.split('/')[-1] if '/' in db_path else db_path
                                    print(f"  🔄 Yedekleme tetiklendi: {db_name} (Kayıt sayısı: {self.save_count[db_path]})")
                                self.create_backup(db_path, temp_path)
                        
                        return True  # Başarılı - ana tabloya yazıldı
                    else:
                        raise Exception("Ana tabloya yazıldığı doğrulanamadı")
                except Exception as final_check:
                    raise Exception(f"Final doğrulama hatası: {final_check}")
                
        except sqlite3.IntegrityError:
            # Zaten mevcut (unique constraint hatası) - cache'e kaydet (bu dosya için)
            with self.url_cache_lock:
                if db_path and db_path not in self.url_cache:
                    self.url_cache[db_path] = {}
                if db_path:
                    self.url_cache[db_path][check_url] = True
            
            # Başarılı (zaten mevcut) - retry sayacını sıfırla
            if db_path and db_path in self.db_retry_count:
                self.db_retry_count[db_path] = 0
            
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
                if db_path:
                    try:
                        # Yeni bağlantı al
                        conn, lock = self.get_db_connection(db_path)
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
                                
                                
                                # Başarılı kayıt sonrası retry sayacını sıfırla
                                if db_path in self.db_retry_count:
                                    self.db_retry_count[db_path] = 0
                                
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
                if db_path:
                    # Deneme sayacını artır
                    self.db_retry_count[db_path] = self.db_retry_count.get(db_path, 0) + 1
                    retry_count = self.db_retry_count[db_path]
                    
                    # Maksimum deneme sayısını kontrol et
                    if retry_count > self.max_db_retries:
                        with self.print_lock:
                            print(f"  ⚠ Veritabanı {retry_count} kez denendi, başarısız. Veritabanı yeniden oluşturulacak: {db_path}")
                        
                        # Bozuk veritabanını sil ve yeniden oluştur
                        try:
                            # ÖNCE BOZUK DOSYADAN URL'LERİ ÇIKAR (silmeden önce)
                            if temp_path and temp_path.exists():
                                try:
                                    with self.print_lock:
                                        print(f"  🔍 Bozuk dosyadan URL'ler çıkarılıyor...")
                                    extracted_urls = self.extract_urls_from_corrupted_database(temp_path)
                                    
                                    if extracted_urls:
                                        with self.print_lock:
                                            print(f"  📋 {len(extracted_urls)} URL tespit edildi, yeniden indirme listesine eklenecek")
                                        
                                        # db_path'ten daire bilgisini çıkar
                                        path_parts = db_path.split('/')
                                        daire = path_parts[-2] if len(path_parts) >= 2 else ''
                                        
                                        # URL'leri yeniden indirme listesine ekle
                                        added_count = 0
                                        for url in extracted_urls:
                                            failed_info = {
                                                'url': url if url.startswith('getDokuman') else f"getDokuman?id={url}",
                                                'title': f"Yeniden indirilecek: {url[:50]}",
                                                'daire': daire,
                                                'esasNo': '',
                                                'kararNo': '',
                                                'kararTarihi': '',
                                                'durum': '',
                                                'decision_data': None,  # Yeniden indirme gerekecek
                                                'needs_redownload': True,  # Yeniden indirme flag'i
                                                'db_path': db_path  # Hangi veritabanı için
                                            }
                                            
                                            # Zaten listede yoksa ekle
                                            if failed_info not in self.failed_save_decisions:
                                                self.failed_save_decisions.append(failed_info)
                                                added_count += 1
                                        
                                        if added_count > 0:
                                            with self.print_lock:
                                                print(f"  ✅ {added_count} URL yeniden indirme listesine eklendi")
                                    else:
                                        with self.print_lock:
                                            print(f"  ⚠ Bozuk dosyadan URL çıkarılamadı, cache'deki URL'ler yeniden indirilecek")
                                except Exception as extract_error:
                                    with self.print_lock:
                                        print(f"  ⚠ URL çıkarma hatası: {extract_error}, cache'deki URL'ler yeniden indirilecek")
                            
                            # Bozuk dosya tespit edildi - sadece log ekle
                            with self.print_lock:
                                print(f"  ⚠ Bozuk veritabanı tespit edildi ve atlandı: {temp_path.name if temp_path else db_path}")
                                print(f"  ℹ️  Dosya silinmedi, manuel yedek yükleme bekleniyor")
                            
                            # db_file_cache'den çıkar
                            if db_path in self.db_file_cache:
                                del self.db_file_cache[db_path]
                            
                            # Bağlantıları temizle
                            if db_path in self.db_connections:
                                try:
                                    self.db_connections[db_path].close()
                                except:
                                    pass
                                del self.db_connections[db_path]
                                if db_path in self.db_locks:
                                    del self.db_locks[db_path]
                            
                            # Bozuk veritabanı için URL cache temizlenmiyor - cache korunuyor
                            # Cache lokal veritabanından yüklendiği için, bozuk veritabanı tespit edildiğinde
                            # cache'deki bilgiler hala geçerli olabilir (veritabanı bozulmadan önceki durum)
                            # Bu yüzden cache temizlenmiyor ve cache'deki URL'ler yeniden indirme listesine eklenmiyor
                        except Exception as cleanup_error:
                            with self.print_lock:
                                print(f"  ⚠ Veritabanı temizleme hatası: {cleanup_error}")
                            
                    # corrupted_db_files listesine ekle
                    if db_path not in self.corrupted_db_files:
                        self.corrupted_db_files.append(db_path)
                    
                    # Deneme sayacını sıfırla (yeniden oluşturuldu)
                    self.db_retry_count[db_path] = 0
                    
                    # Yeni veritabanı oluşturmayı dene
                    try:
                        conn, lock = self.get_db_connection(db_path)
                        with lock:
                            cursor = conn.cursor()
                            # URL zaten varsa atla
                            cursor.execute("SELECT id FROM decisions WHERE url = ?", (check_url,))
                            if cursor.fetchone():
                                # Cache'e kaydet
                                with self.url_cache_lock:
                                    if db_path not in self.url_cache:
                                        self.url_cache[db_path] = {}
                                    self.url_cache[db_path][check_url] = True
                                return True
                            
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
                            
                            # WAL checkpoint yap
                            try:
                                conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
                            except:
                                pass
                            
                            # Doğrula
                            inserted_id = cursor.lastrowid
                            cursor.execute("SELECT id FROM decisions WHERE id = ? AND url = ?", (inserted_id, check_url))
                            if cursor.fetchone():
                                with self.print_lock:
                                    print(f"  ✅ Yeniden oluşturulan veritabanına başarıyla kaydedildi")
                                
                                
                                # Cache'e kaydet
                                with self.url_cache_lock:
                                    if db_path not in self.url_cache:
                                        self.url_cache[db_path] = {}
                                    self.url_cache[db_path][check_url] = True
                                
                                # Başarılı kayıt sonrası retry sayacını sıfırla
                                if db_path in self.db_retry_count:
                                    self.db_retry_count[db_path] = 0
                                
                                return True
                    except Exception as recreate_error:
                        with self.print_lock:
                            print(f"  ⚠ Veritabanı yeniden oluşturma başarısız: {recreate_error}")
                        
                        # Başarısız, failed listesine ekle
                        failed_info = {
                            'url': check_url,
                            'title': decision_data.get('title', ''),
                            'daire': decision_data.get('metadata', {}).get('daire', ''),
                            'esasNo': decision_data.get('metadata', {}).get('esasNo', ''),
                            'kararNo': decision_data.get('metadata', {}).get('kararNo', ''),
                            'kararTarihi': decision_data.get('metadata', {}).get('kararTarihi', ''),
                            'durum': decision_data.get('metadata', {}).get('durum', ''),
                            'decision_data': decision_data,
                            'db_path': db_path  # Hangi veritabanı için
                        }
                        if failed_info not in self.failed_save_decisions:
                            self.failed_save_decisions.append(failed_info)
                            with self.print_lock:
                                print(f"  📝 Veritabanı hatası olan karar listeye eklendi (Toplam: {len(self.failed_save_decisions)})")
                        return False
                    
                    if db_path in self.db_connections:
                        try:
                            self.db_connections[db_path].close()
                        except:
                            pass
                        del self.db_connections[db_path]
                        if db_path in self.db_locks:
                            del self.db_locks[db_path]
                    
                    # corrupted_db_files listesine ekle
                    if db_path not in self.corrupted_db_files:
                        self.corrupted_db_files.append(db_path)
                        with self.print_lock:
                            print(f"  ⚠ Bozuk veritabanı listeye eklendi: {db_path} [Deneme {retry_count}/{self.max_db_retries}]")
                    
                    # "database disk image is malformed" hatası için veri kurtarma
                    if is_malformed:
                        try:
                            # ÖNCE VERİ KURTARMA DENEMESİ YAP
                            recovered_db_path = None
                            if temp_path and temp_path.exists():
                                with self.print_lock:
                                    print(f"  🔄 Bozuk veritabanından veri kurtarılıyor...")
                                
                                # Veri kurtarma dene
                                recovered_db_path = self.recover_corrupted_database(temp_path, db_path)
                                
                                # Bozuk dosyayı yedekle
                                backup_dir = temp_path.parent / "corrupted_backups"
                                backup_dir.mkdir(exist_ok=True)
                                backup_path = backup_dir / f"{temp_path.stem}_corrupted_{int(time.time())}.db"
                                try:
                                    import shutil
                                    shutil.copy2(temp_path, backup_path)
                                    with self.print_lock:
                                        print(f"  💾 Bozuk dosya yedeklendi: {backup_path}")
                                except Exception as backup_error:
                                    pass
                            
                            # Bozuk dosya tespit edildi - sadece log ekle ve atla
                            with self.print_lock:
                                print(f"  ⚠ Bozuk veritabanı tespit edildi ve atlandı: {temp_path.name if temp_path else db_path}")
                                print(f"  ℹ️  Dosya silinmedi, manuel yedek yükleme bekleniyor")
                            
                            # db_file_cache'den çıkar
                            if db_path in self.db_file_cache:
                                del self.db_file_cache[db_path]
                            
                            # Bozuk dosya için kaydetme işlemini atla
                            return False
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
                db_path = self.get_db_path(decision_data)
                
                if db_path not in decisions_by_db:
                    decisions_by_db[db_path] = []
                decisions_by_db[db_path].append(decision_data)
            except:
                continue
        
        # Her DB için batch insert yap
        for db_path, db_decisions in decisions_by_db.items():
            try:
                conn, lock = self.get_db_connection(db_path)
                temp_path = self.get_temp_db_path(db_path)
                
                with lock:
                    cursor = conn.cursor()
                    batch_data = []
                    saved_urls = []  # Başarıyla kaydedilen URL'ler (cache için)
                    
                    for decision_data in db_decisions:
                        check_url = decision_data.get('url', '')
                        base_url = f"{self.base_url}/"
                        if check_url.startswith(base_url):
                            check_url = check_url[len(base_url):]
                        
                        cursor.execute("SELECT id FROM decisions WHERE url = ?", (check_url,))
                        if cursor.fetchone():
                            # Zaten mevcut - cache'e kaydet (True)
                            with self.url_cache_lock:
                                if db_path not in self.url_cache:
                                    self.url_cache[db_path] = {}
                                self.url_cache[db_path][check_url] = True
                            continue
                        
                        batch_data.append((
                            decision_data.get('title', ''),
                            check_url,
                            decision_data.get('content', ''),
                            json.dumps(decision_data.get('metadata', {})),
                            json.dumps(decision_data.get('legislation', []))
                        ))
                        saved_urls.append(check_url)  # Kaydedilecek URL'leri sakla
                    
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
                        
                        # Cache'e kaydet (True) - bu dosya için (batch olarak)
                        with self.url_cache_lock:
                            if db_path not in self.url_cache:
                                self.url_cache[db_path] = {}
                            # Başarıyla kaydedilen tüm URL'leri cache'e ekle
                            for check_url in saved_urls:
                                self.url_cache[db_path][check_url] = True
                        
                        
            except Exception as e:
                with self.print_lock:
                    print(f"  ✗ SQLite batch kayıt hatası ({db_path}): {e}")
                continue
        
        return saved_count
    
    def upload_dirty_databases(self, max_count: Optional[int] = None):
        """Yüklenmeyi bekleyen veritabanlarını pCloud'a yükle - ŞİMDİLİK DEVRE DIŞI"""
        # pCloud yükleme işlemleri geçici olarak devre dışı bırakıldı - sadece lokal kayıt yapılıyor
        return
        # if not self.pcloud_enabled or not self.dirty_databases:
        #     return
        
        upload_count = 0
        max_upload = max_count or len(self.dirty_databases)
        
        for db_path in list(self.dirty_databases)[:max_upload]:
            try:
                temp_path = self.get_temp_db_path(db_path)
                if not temp_path.exists():
                    # Dosya yok, listeden çıkar
                    self.dirty_databases.discard(db_path)
                    continue
                
                # Veritabanı bağlantısını kapat (yükleme için)
                if db_path in self.db_connections:
                    try:
                        conn = self.db_connections[db_path]
                        # WAL checkpoint yap
                        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
                        conn.commit()
                        conn.close()
                    except:
                        try:
                            self.db_connections[db_path].close()
                        except:
                            pass
                    del self.db_connections[db_path]
                    if db_path in self.db_locks:
                        del self.db_locks[db_path]
                
                # Lokal dosya zaten kaydedildi
                self.dirty_databases.discard(db_path)
                upload_count += 1
                # Dosya cache'ini güncelle
                if db_path in self.db_file_cache:
                    self.db_file_cache[db_path] = (temp_path, time.time())
                
            except Exception as e:
                with self.print_lock:
                    print(f"  ⚠ Yükleme hatası ({db_path}): {e}")
                continue
        
        if upload_count > 0:
            with self.print_lock:
                # Sadece toplu yükleme mesajı göster (her dosya için ayrı mesaj yok)
                print(f"  💾 {upload_count} veritabanı pCloud'a yüklendi (Kalan: {len(self.dirty_databases)} yükleme bekliyor)")
            # pCloud yükleme devre dışı - checkpoint oluşturma gerekmiyor
    
    def create_backup(self, db_path: str, temp_path: Path):
        """Veritabanı için yedek oluştur - VERİTABANI TAMAMLANANA KADAR YEDEKLER SİLİNMEZ"""
        try:
            if not temp_path.exists():
                return
            
            backup_dir = temp_path.parent / "backups"
            backup_dir.mkdir(exist_ok=True)
            
            # Tarih-saat ile yedek ismi
            from datetime import datetime
            timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
            backup_path = backup_dir / f"{temp_path.stem}_backup_{timestamp}.db"
            
            import shutil
            shutil.copy2(temp_path, backup_path)
            
            # ÖNEMLİ: Yedekler hiçbir zaman silinmez, değiştirilmez, korunur
            # Tüm yedekler kalıcı olarak saklanır (veritabanı tamamlanmış olsa bile)
            
            with self.print_lock:
                db_name = db_path.split('/')[-1] if '/' in db_path else db_path
                print(f"  💾 Yedek oluşturuldu: {db_name} -> {backup_path.name} (Toplam kayıt: {self.save_count.get(db_path, 0)})")
        except Exception as e:
            with self.print_lock:
                print(f"  ⚠ Yedekleme hatası: {e}")
    
    def cleanup(self, close_browser: bool = False):
        """Temizlik işlemleri"""
        # Kalan dirty_databases'i yükle
        if self.dirty_databases:
            remaining_count = len(self.dirty_databases)
            with self.print_lock:
                print(f"  💾 Kalan {remaining_count} veritabanı yükleniyor...")
            
            try:
                # pCloud yükleme - ŞİMDİLİK DEVRE DIŞI
                # self.upload_dirty_databases()
                pass
                
                # Yükleme sonucunu göster
                still_remaining = len(self.dirty_databases)
                if still_remaining == 0:
                    with self.print_lock:
                        print(f"  ✅ Tüm veritabanları başarıyla yüklendi")
                else:
                    with self.print_lock:
                        print(f"  ⚠ {still_remaining} veritabanı yüklenemedi (sonraki çalıştırmada tekrar denenecek)")
            except KeyboardInterrupt:
                with self.print_lock:
                    print(f"\n  ⚠ Yükleme işlemi iptal edildi")
                    print(f"  ℹ️  {len(self.dirty_databases)} veritabanı yüklenmeyi bekliyor (sonraki çalıştırmada otomatik yüklenecek)")
                    print(f"  ℹ️  Veritabanları güvenli (WAL mode kullanıldığı için bozulmaz)")
                raise  # KeyboardInterrupt'ı tekrar fırlat
            except Exception as e:
                with self.print_lock:
                    print(f"  ⚠ Yükleme sırasında hata: {e}")
                    print(f"  ℹ️  {len(self.dirty_databases)} veritabanı yüklenmeyi bekliyor (sonraki çalıştırmada tekrar denenecek)")
        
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
    
    # ========== Veri Kurtarma Fonksiyonu ==========
    
    def recover_corrupted_database(self, corrupted_path: Path, db_path: str) -> Optional[Path]:
        """Bozuk SQLite veritabanından veri kurtar ve yeni dosyaya kaydet"""
        try:
            recovered_db_path = self.get_temp_db_path(db_path)
            recovered_db_path = recovered_db_path.parent / f"{recovered_db_path.stem}_recovered.db"
            recovered_db_path.parent.mkdir(parents=True, exist_ok=True)
            
            # Yeni veritabanı oluştur
            new_conn = sqlite3.connect(str(recovered_db_path), check_same_thread=False)
            new_conn.execute("PRAGMA journal_mode=WAL")
            new_conn.execute("PRAGMA synchronous=NORMAL")
            self._create_tables(new_conn)
            new_cursor = new_conn.cursor()
            
            recovered_count = 0
            
            # 1. SQLite .dump komutu ile veri çıkar
            try:
                import subprocess
                import tempfile
                
                # .dump komutu ile veri çıkar
                dump_file = tempfile.NamedTemporaryFile(mode='w', suffix='.sql', delete=False, encoding='utf-8')
                dump_file_path = Path(dump_file.name)
                dump_file.close()
                
                result = subprocess.run(
                    ['sqlite3', str(corrupted_path), '.dump'],
                    stdout=open(dump_file_path, 'w', encoding='utf-8'),
                    stderr=subprocess.PIPE,
                    timeout=10
                )
                
                if result.returncode == 0 and dump_file_path.exists() and dump_file_path.stat().st_size > 0:
                    # Dump dosyasını oku ve INSERT komutlarını çalıştır
                    with open(dump_file_path, 'r', encoding='utf-8') as f:
                        dump_content = f.read()
                        
                        # INSERT INTO decisions komutlarını bul
                        import re
                        insert_pattern = r"INSERT INTO\s+decisions\s+[^;]+;"
                        inserts = re.findall(insert_pattern, dump_content, re.IGNORECASE | re.DOTALL)
                        
                        for insert_stmt in inserts:
                            try:
                                new_cursor.execute(insert_stmt)
                                recovered_count += 1
                            except sqlite3.IntegrityError:
                                # Zaten mevcut, atla
                                pass
                            except Exception:
                                # Bu INSERT başarısız, devam et
                                continue
                    
                    dump_file_path.unlink()  # Geçici dump dosyasını sil
                    
                    if recovered_count > 0:
                        new_conn.commit()
                        new_conn.close()
                        with self.print_lock:
                            print(f"  ✅ {recovered_count} kayıt .dump ile kurtarıldı")
                        return recovered_db_path
            except Exception as dump_error:
                # .dump başarısız
                pass
            finally:
                try:
                    if 'dump_file_path' in locals() and dump_file_path.exists():
                        dump_file_path.unlink()
                except:
                    pass
            
            # 2. Manuel okuma denemesi (daha riskli ama bazı durumlarda çalışır)
            try:
                # Bozuk dosyayı farklı modlarda açmayı dene
                for mode in ['ro']:
                    try:
                        uri = f'file:{corrupted_path}?mode={mode}'
                        temp_conn = sqlite3.connect(uri, uri=True, timeout=10)
                        temp_cursor = temp_conn.cursor()
                        
                        # decisions tablosunu oku
                        temp_cursor.execute("SELECT title, url, content, metadata_json, legislation_json FROM decisions")
                        rows = temp_cursor.fetchall()
                        
                        if rows:
                            for row in rows:
                                try:
                                    new_cursor.execute("""
                                        INSERT OR IGNORE INTO decisions (title, url, content, metadata_json, legislation_json)
                                        VALUES (?, ?, ?, ?, ?)
                                    """, row)
                                    recovered_count += 1
                                except:
                                    continue
                            
                            if recovered_count > 0:
                                new_conn.commit()
                                temp_conn.close()
                                new_conn.close()
                                with self.print_lock:
                                    print(f"  ✅ {recovered_count} kayıt manuel okuma ile kurtarıldı")
                                return recovered_db_path
                        
                        temp_conn.close()
                        break  # Başarılı oldu
                    except:
                        continue
            except Exception as read_error:
                pass
            
            # Kurtarma başarısız
            new_conn.close()
            if recovered_db_path.exists():
                recovered_db_path.unlink()
            return None
            
        except Exception as e:
            with self.print_lock:
                print(f"  ⚠ Veri kurtarma hatası: {e}")
            return None
    
    def extract_urls_from_corrupted_database(self, corrupted_path: Path) -> List[str]:
        """Bozuk SQLite veritabanından okunabilir URL'leri çıkar"""
        urls = []
        
        try:
            # 1. SQLite .dump komutu ile URL'leri çıkar
            try:
                import subprocess
                import tempfile
                import re
                
                # .dump komutu ile veri çıkar
                dump_file = tempfile.NamedTemporaryFile(mode='w', suffix='.sql', delete=False, encoding='utf-8')
                dump_file_path = Path(dump_file.name)
                dump_file.close()
                
                result = subprocess.run(
                    ['sqlite3', str(corrupted_path), '.dump'],
                    stdout=open(dump_file_path, 'w', encoding='utf-8'),
                    stderr=subprocess.PIPE,
                    timeout=10
                )
                
                if result.returncode == 0 and dump_file_path.exists() and dump_file_path.stat().st_size > 0:
                    # Dump dosyasını oku ve URL'leri çıkar
                    with open(dump_file_path, 'r', encoding='utf-8') as f:
                        dump_content = f.read()
                        
                        # INSERT INTO decisions komutlarından URL'leri çıkar
                        # Pattern: INSERT INTO decisions ... VALUES (..., 'url', ...)
                        # URL genelde 2. veya 3. sütunda olabilir
                        url_pattern = r"VALUES\s*\([^)]*'([^']*getDokuman[^']*)'"
                        found_urls = re.findall(url_pattern, dump_content, re.IGNORECASE | re.DOTALL)
                        urls.extend(found_urls)
                        
                        # Alternatif: Tüm INSERT satırlarını bul ve URL'leri çıkar
                        insert_lines = re.findall(r"INSERT INTO\s+decisions[^;]+;", dump_content, re.IGNORECASE | re.DOTALL)
                        for insert_line in insert_lines:
                            # URL'yi bul (getDokuman içeren string)
                            url_matches = re.findall(r"'([^']*getDokuman[^']*)'", insert_line, re.IGNORECASE)
                            urls.extend(url_matches)
                    
                    dump_file_path.unlink()
            except Exception as dump_error:
                pass
            finally:
                try:
                    if 'dump_file_path' in locals() and dump_file_path.exists():
                        dump_file_path.unlink()
                except:
                    pass
            
            # 2. Manuel okuma denemesi (kısmi okuma)
            try:
                uri = f'file:{corrupted_path}?mode=ro'
                temp_conn = sqlite3.connect(uri, uri=True, timeout=10)
                temp_cursor = temp_conn.cursor()
                
                # Sadece URL'leri oku (daha hafif)
                try:
                    temp_cursor.execute("SELECT url FROM decisions")
                    rows = temp_cursor.fetchall()
                    for row in rows:
                        if row and row[0]:
                            urls.append(row[0])
                except:
                    # URL sütunu okunamıyor, tüm sütunları dene
                    try:
                        temp_cursor.execute("SELECT * FROM decisions LIMIT 1000")  # Limit ile dene
                        rows = temp_cursor.fetchall()
                        for row in rows:
                            # URL genelde 2. sütun (title, url, ...)
                            if len(row) >= 2 and row[1]:
                                url = row[1]
                                if isinstance(url, str) and ('getDokuman' in url or url.isdigit()):
                                    urls.append(url)
                    except:
                        pass
                
                temp_conn.close()
            except Exception as read_error:
                pass
            
            # URL'leri temizle ve unique yap
            unique_urls = []
            seen = set()
            for url in urls:
                if url and url not in seen:
                    # Base URL'i çıkar
                    base_url = f"{self.base_url}/"
                    if url.startswith(base_url):
                        url = url[len(base_url):]
                    elif not url.startswith("getDokuman"):
                        # Sadece ID varsa formatla
                        if url.isdigit():
                            url = f"getDokuman?id={url}"
                        elif "id=" in url:
                            # Zaten formatlanmış
                            pass
                        else:
                            # Geçersiz URL, atla
                            continue
                    
                    unique_urls.append(url)
                    seen.add(url)
            
            if len(unique_urls) > 0:
                with self.print_lock:
                    print(f"  ✅ {len(unique_urls)} URL başarıyla çıkarıldı")
            
            return unique_urls
            
        except Exception as e:
            with self.print_lock:
                print(f"  ⚠ URL çıkarma hatası: {e}")
            return []
    
    # ========== Arama Fonksiyonu (FTS5 ile) ==========
    
    def search_in_db(self, search_term: str, limit: Optional[int] = None, offset: int = 0, court_type: Optional[str] = None, court_name: Optional[str] = None) -> Tuple[List[Dict], int]:
        """
        pCloud'daki veritabanlarında FTS5 ile arama yap
        Returns: (results, total_count)
        """
        results = []
        # Lokal veritabanı path'leri - şimdilik boş (gerekirse eklenebilir)
        db_paths = []
        
        if court_type:
            db_paths = [p for p in db_paths if f"/{court_type}/" in p]
        if court_name:
            db_paths = [p for p in db_paths if f"/{court_name}/" in p]
        
        # Önce toplam sayıyı bul
        total_count = 0
        for db_path in db_paths:
            try:
                conn, lock = self.get_db_connection(db_path)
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
        for db_path in db_paths:
            try:
                conn, lock = self.get_db_connection(db_path)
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
                            'db_source': db_path.split('/')[-2]  # Daire adı
                        })
            except Exception as e:
                print(f"Arama hatası ({db_path}): {e}")
        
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
    import atexit

    scraper = None
    emergency_checkpoint_data = {}  # Acil durum checkpoint verileri
    
    def emergency_cleanup():
        """Acil durum cleanup - script herhangi bir şekilde sonlanırsa çağrılır"""
        global emergency_checkpoint_data

        try:
            # Checkpoint'i güncelle
            if emergency_checkpoint_data and scraper is not None:
                checkpoint_file = scraper.checkpoint_path / "adaletcheckpoint.json"
                try:
                    # Mevcut checkpoint'i oku
                    with open(checkpoint_file, 'r', encoding='utf-8-sig') as f:
                        checkpoint = json.load(f)

                    # Emergency verilerini güncelle
                    checkpoint.update({
                        'current_mahkeme_index': emergency_checkpoint_data.get('current_mahkeme_index', 0),
                        'current_mahkeme_name': emergency_checkpoint_data.get('current_mahkeme_name', ''),
                        'current_checkpoint_prefix': emergency_checkpoint_data.get('current_checkpoint_prefix', ''),
                        'last_page': emergency_checkpoint_data.get('last_page', 1),
                        'total_saved': emergency_checkpoint_data.get('total_saved', 0),
                        'total_processed': emergency_checkpoint_data.get('total_processed', 0),
                    })

                    # Mahkemeler checkpoint'ini güncelle
                    if 'mahkemeler' not in checkpoint:
                        checkpoint['mahkemeler'] = {}

                    checkpoint_prefix = emergency_checkpoint_data.get('checkpoint_prefix', '')
                    if checkpoint_prefix:
                        if checkpoint_prefix not in checkpoint['mahkemeler']:
                            checkpoint['mahkemeler'][checkpoint_prefix] = {}
                        checkpoint['mahkemeler'][checkpoint_prefix]['last_page'] = emergency_checkpoint_data.get('last_page', 1)

                    # Checkpoint'i kaydet
                    with open(checkpoint_file, 'w', encoding='utf-8') as f:
                        json.dump(checkpoint, f, indent=2, ensure_ascii=False)

                    print(f"\n💾 Acil durum: Checkpoint güncellendi - {emergency_checkpoint_data.get('current_mahkeme_name', '')}")

                except Exception as e:
                    print(f"\n⚠ Acil durum checkpoint güncelleme hatası: {e}")

            # Normal cleanup
            if scraper is not None:
                try:
                    # pCloud yükleme - ŞİMDİLİK DEVRE DIŞI
                    # if scraper.pcloud_enabled and scraper.dirty_databases:
                    #     print(f"\n💾 Acil durum: Bekleyen {len(scraper.dirty_databases)} veritabanı yükleniyor...")
                    #     scraper.upload_dirty_databases()
                    scraper.cleanup()
                except:
                    pass
        except:
            pass
    
    # Acil durum cleanup'ı kaydet
    atexit.register(emergency_cleanup)
    
    try:
        print("\n" + "=" * 50)
        print("Yargıtay Karar Arama ve Görüntüleme - SQLite + FTS5")
        print("=" * 50)
        print("🚀 Script başlatılıyor...\n")
        
        print("   🔄 Scraper oluşturuluyor...")
        scraper = YargitayScraperSQLite()
        print("   ✓ Scraper oluşturuldu\n")
        
        # Acil durum cleanup için scraper'ı global scope'a al
        globals()['scraper'] = scraper
        
        # Cookie gerekmez - JSESSIONID otomatik yönetilir
        print("✓ Session hazır (JSESSIONID otomatik yönetilecek)\n")
        
        # İlk çalıştırmada bozuk dosya kontrolü artık yapılmıyor
        # Her veritabanı geçişinde o veritabanı için kontrol yapılacak
        
        # Mahkeme listesi - Dinamik olarak /index endpoint'inden çek
        print("\n📋 Mahkeme listesi dinamik olarak alınıyor...")
        bam_hukuk_mahkemeleri = scraper.fetch_mahkeme_listesi()
        
        # Eğer boş liste gelirse, birkaç kez daha dene
        retry_count = 0
        max_retries = 3
        while not bam_hukuk_mahkemeleri and retry_count < max_retries:
            retry_count += 1
            wait_time = retry_count * 20  # 20s, 40s, 60s
            print(f"  ⚠ Mahkeme listesi alınamadı, {wait_time} saniye bekleniyor ve tekrar deneniyor ({retry_count}/{max_retries})...")
            time.sleep(wait_time)
            scraper.reset_session()
            bam_hukuk_mahkemeleri = scraper.fetch_mahkeme_listesi()
        
        if not bam_hukuk_mahkemeleri:
            print("  ⚠ Mahkeme listesi alınamadı, boş liste ile devam ediliyor...")
            print("  ℹ️  Script durduruluyor - mahkeme listesi gerekli")
            return
        
        print(f"  ✅ {len(bam_hukuk_mahkemeleri)} adet BAM Hukuk Mahkemesi bulundu\n")
        
        # Her mahkeme için İstinaf formatında entry oluştur
        MAHKEME_LISTESI = []
        for mahkeme_adi in bam_hukuk_mahkemeleri:
            # Checkpoint prefix oluştur (dosya adı için güvenli)
            checkpoint_prefix = re.sub(r'[<>:"/\\|?*\s]', '_', mahkeme_adi.lower())
            checkpoint_prefix = re.sub(r'[ğüşıöçĞÜŞİÖÇ]', lambda m: {'ğ': 'g', 'ü': 'u', 'ş': 's', 'ı': 'i', 'ö': 'o', 'ç': 'c', 'Ğ': 'G', 'Ü': 'U', 'Ş': 'S', 'İ': 'I', 'Ö': 'O', 'Ç': 'C'}.get(m.group(), m.group()), checkpoint_prefix)
            
            MAHKEME_LISTESI.append({
                "name": mahkeme_adi,
                "birimHukukMah": mahkeme_adi,
                "checkpoint_prefix": checkpoint_prefix
            })
        
        # Mahkemeleri numara ve alfabetik sırasına göre sırala
        # Önce daire numarasına göre, sonra alfabetik sırala
        def mahkeme_siralama(mahkeme):
            name = mahkeme["name"]
            
            # Numara çıkar (örn: "3. Hukuk Dairesi" -> 3, "1. Ceza Dairesi" -> 1)
            numara_match = re.search(r'(\d+)\.\s*(?:Hukuk|Ceza)', name)
            if numara_match:
                numara = int(numara_match.group(1))
            else:
                # Genel Kurul veya diğer özel isimler için özel sıralama
                if 'Genel Kurul' in name:
                    if 'Büyük' in name:
                        numara = 0  # Büyük Genel Kurul en başta
                    elif 'Hukuk' in name:
                        numara = 1  # Hukuk Genel Kurulu
                    elif 'Ceza' in name:
                        numara = 2  # Ceza Genel Kurulu
                    else:
                        numara = 3
                elif 'Başkanlar Kurulu' in name:
                    numara = 4  # Başkanlar Kurulları
                else:
                    numara = 9999  # Diğerleri en sona
            
            return (numara, name)
        
        MAHKEME_LISTESI.sort(key=mahkeme_siralama)
        print(f"  📋 Mahkemeler numara ve alfabetik sırasına göre sıralandı")
        
        # Global checkpoint dosyası - tek bir checkpoint tüm mahkemeler için
        checkpoint_name = "adaletcheckpoint.json"
        temp_checkpoint = Path(scraper.checkpoint_path) / checkpoint_name
        checkpoint_file_found = None
        
        # Checkpoint lokal dosyadan yükleniyor
        # Önce lokal checkpoint path'ini kontrol et
        if temp_checkpoint.exists():
            checkpoint_file_found = str(temp_checkpoint)
            print(f"📌 Global checkpoint lokal dizinde bulundu: {checkpoint_file_found}")
        else:
            # Debug: Checkpoint path'ini göster
            print(f"  🔍 Checkpoint aranıyor: {temp_checkpoint}")
            print(f"  🔍 Checkpoint path var mı: {temp_checkpoint.exists()}")
            print(f"  🔍 Checkpoint klasörü var mı: {temp_checkpoint.parent.exists()}")
            if temp_checkpoint.parent.exists():
                # Klasör var ama dosya yok, dosyaları listele
                files = list(temp_checkpoint.parent.glob("*.json"))
                print(f"  🔍 Klasördeki JSON dosyaları: {[f.name for f in files]}")
        
        # Checkpoint dosyası path'i (kaydetme için - geçici dizin)
        # Her zaman tanımla (exception handler'da kullanılabilmesi için)
        checkpoint_file = str(temp_checkpoint)
            
        # Checkpoint'i yükle ve hangi mahkemeden başlanacağını belirle
        current_mahkeme_index = 0
        start_page = 1
        total_saved = [0]  # Liste olarak tanımla (wait_with_save için)
        total_processed = 0
        mahkemeler_checkpoint = {}  # Her mahkeme için sonkarar bilgileri
        start_time = time.time()  # Başlangıç zamanı (toplam süre için)
        last_1000_time = time.time()  # Son 1000 karar için başlangıç zamanı (her 1000'de resetlenecek)
        checkpoint_loaded = False  # Checkpoint yükleme durumu
        
        # Checkpoint yoksa listeleri başlat
        if not checkpoint_file_found:
            print(f"📌 Checkpoint dosyası bulunamadı, yeni başlangıç yapılıyor...")
            scraper.skipped_decisions = []
            scraper.skipped_pages = []
            scraper.failed_save_decisions = []
            scraper.corrupted_db_files = []
        else:
            # Checkpoint'i yükle
            print(f"📌 Checkpoint dosyası bulundu, yükleniyor: {checkpoint_file_found}")
            
            # Dosya varlığını ve boyutunu kontrol et
            checkpoint_path = Path(checkpoint_file_found)
            if not checkpoint_path.exists():
                print(f"  ⚠ Checkpoint dosyası bulunamadı: {checkpoint_file_found}")
            else:
                file_size = checkpoint_path.stat().st_size
                print(f"  ℹ️  Checkpoint dosya boyutu: {file_size} bytes")
                
                try:
                    with open(checkpoint_file_found, 'r', encoding='utf-8') as f:
                        content = f.read()
                    print(f"  ℹ️  Dosya okundu, içerik uzunluğu: {len(content)} karakter")
                    
                    checkpoint = json.loads(content)
                    checkpoint_loaded = True
                    print(f"  ✅ Checkpoint başarıyla yüklendi")
                    
                    # Checkpoint'ten bilgileri al
                    # NOT: current_mahkeme_index her zaman 0'dan başlar (tüm mahkemeler işlenir)
                    # Her mahkeme kendi checkpoint'indeki last_page'den devam eder
                    current_mahkeme_index = 0  # Her zaman ilk mahkemeden başla
                    start_page = checkpoint.get('last_page', 1) + 1  # Bu artık kullanılmıyor, her mahkeme kendi checkpoint'inden devam ediyor
                    total_saved = [checkpoint.get('total_saved', 0)]
                    total_processed = checkpoint.get('total_processed', 0)
                    
                    # Her mahkeme için sonkarar bilgilerini yükle
                    mahkemeler_checkpoint = checkpoint.get('mahkemeler', {})
                    
                    # Atlanan kararları yükle
                    scraper.skipped_decisions = checkpoint.get('skipped_decisions', [])
                    if not isinstance(scraper.skipped_decisions, list):
                        scraper.skipped_decisions = []
                    scraper.skipped_decisions = [
                        item for item in scraper.skipped_decisions
                        if isinstance(item, dict) and 'url' in item
                    ]
                    
                    # Atlanan sayfaları yükle
                    scraper.skipped_pages = checkpoint.get('skipped_pages', [])
                    if not isinstance(scraper.skipped_pages, list):
                        scraper.skipped_pages = []
                    scraper.skipped_pages = [
                        item for item in scraper.skipped_pages
                        if isinstance(item, (int, str)) and (isinstance(item, int) or str(item).isdigit())
                    ]
                    
                    # Veritabanı kayıt hatası olan kararları yükle
                    scraper.failed_save_decisions = checkpoint.get('failed_save_decisions', [])
                    if not isinstance(scraper.failed_save_decisions, list):
                        scraper.failed_save_decisions = []
                    scraper.failed_save_decisions = [
                        item for item in scraper.failed_save_decisions
                        if isinstance(item, dict) and 'url' in item
                    ]
                    
                    # Bozuk veritabanı dosyalarını yükle
                    scraper.corrupted_db_files = checkpoint.get('corrupted_db_files', [])
                    if not isinstance(scraper.corrupted_db_files, list):
                        scraper.corrupted_db_files = []
                    scraper.corrupted_db_files = [
                        item for item in scraper.corrupted_db_files
                        if isinstance(item, str) and item.strip()
                    ]
                    
                    # Cache artık checkpoint'ten yüklenmiyor - her kurul/daire başında pCloud'dan çekiliyor
                    
                    current_mahkeme_name = checkpoint.get('current_mahkeme_name', '')
                    if current_mahkeme_name:
                        print(f"  📍 Checkpoint'te kayıtlı son mahkeme: {current_mahkeme_name}")
                    print(f"  ℹ️  Tüm mahkemeler işlenecek, her mahkeme kendi checkpoint'indeki sayfadan devam edecek")
                            
                except json.JSONDecodeError as e:
                    print(f"  ⚠ Checkpoint JSON parse hatası: {e}")
                    print(f"  🔧 Baştan başlanacak...")
                    current_mahkeme_index = 0
                    start_page = 1
                    total_saved = [0]
                    total_processed = 0
                    scraper.skipped_decisions = []
                    scraper.skipped_pages = []
                    scraper.failed_save_decisions = []
                    scraper.corrupted_db_files = []
                except Exception as e:
                    print(f"  ⚠ Checkpoint yükleme hatası: {e}")
                    current_mahkeme_index = 0
                    start_page = 1
                    total_saved = [0]
                    total_processed = 0
                    scraper.skipped_decisions = []
                    scraper.skipped_pages = []
                    scraper.failed_save_decisions = []
                    scraper.corrupted_db_files = []
        
        # Checkpoint yüklendiyse, en son kullanılan veritabanını kontrol et
        if checkpoint_loaded:
            current_mahkeme_name = checkpoint.get('current_mahkeme_name', '')
            current_checkpoint_prefix = checkpoint.get('current_checkpoint_prefix', '')
            
            if current_mahkeme_name and current_checkpoint_prefix:
                print("\n" + "=" * 50)
                print("🔄 SON VERİTABANI SENKRONİZASYON KONTROLÜ")
                print("=" * 50)
                print(f"  En son kullanılan veritabanı: {current_mahkeme_name}")
                
                try:
                    # Mahkeme bilgisini bul
                    target_mahkeme = None
                    for mahkeme in MAHKEME_LISTESI:
                        if mahkeme.get('name') == current_mahkeme_name or mahkeme.get('checkpoint_prefix') == current_checkpoint_prefix:
                            target_mahkeme = mahkeme
                            break
                    
                    if target_mahkeme:
                        mahkeme_name = target_mahkeme["name"]
                        
                        # pCloud path'i al
                        temp_decision_data = {
                            'metadata': {
                                'daire': mahkeme_name
                            }
                        }
                        db_path = scraper.get_db_path(temp_decision_data)
                        local_db_path = scraper.get_temp_db_path(db_path)
                        
                        # Local veritabanı var mı?
                        if local_db_path.exists():
                            # Local veritabanından kararları oku
                            import sqlite3
                            local_conn = sqlite3.connect(str(local_db_path), check_same_thread=False)
                            local_cursor = local_conn.cursor()
                            local_cursor.execute("SELECT url FROM decisions")
                            local_urls = set(row[0] for row in local_cursor.fetchall())
                            local_conn.close()
                            
                            if local_urls:
                                # Lokal veritabanı zaten mevcut, senkronizasyon gerekmiyor
                                print(f"  ✅ Lokal veritabanı mevcut: {mahkeme_name}")
                            else:
                                print(f"  ℹ️  Local'de karar yok, senkronizasyon gerekmiyor")
                        else:
                            print(f"  ℹ️  Local veritabanı bulunamadı, senkronizasyon gerekmiyor")
                    else:
                        print(f"  ⚠ Mahkeme bilgisi bulunamadı: {current_mahkeme_name}")
                
                except Exception as e:
                    print(f"  ⚠ Senkronizasyon kontrolü hatası: {e}")
                    import traceback
                    traceback.print_exc()
                
                print("  ✅ Senkronizasyon kontrolü tamamlandı\n")
        
        # Mahkeme listesinden kaldığı yerden başla
        for mahkeme_index in range(current_mahkeme_index, len(MAHKEME_LISTESI)):
            mahkeme = MAHKEME_LISTESI[mahkeme_index]
            mahkeme_name = mahkeme.get("name", "")
            if not mahkeme_name:
                mahkeme_name = mahkeme.get("birimHukukMah", "")
            checkpoint_prefix = mahkeme["checkpoint_prefix"]
            
            try:
                print("\n" + "=" * 50)
                print(f"🔍 {mahkeme_name} için indirme başlatılıyor...")
                print("=" * 50)
                
                # Önceki kurul/daire cache'ini temizle
                with scraper.url_cache_lock:
                    scraper.url_cache.clear()
                print(f"  🧹 Önceki cache temizlendi")
                
                # Bu kurul/daire için veritabanı path'ini belirle ve URL cache'ini yükle
                # Örnek bir decision_data oluşturarak veritabanı path'ini al
                # Yeni API'de mahkeme listesi direkt daire isimlerini içeriyor
                temp_decision_data = {
                    'metadata': {
                        'daire': mahkeme.get('name', '') or mahkeme_name
                    }
                }
                try:
                    db_path = scraper.get_db_path(temp_decision_data)
                    # Cache yükleme işlemi kaldırıldı - batch kontrol kullanılacak (daha hızlı)
                    print(f"  ℹ️  Batch kontrol kullanılacak (cache yükleme atlandı)")
                except Exception as e:
                    print(f"  ⚠ Veritabanı path hatası: {e}")
                    # Devam et
                
                # Bu mahkeme için checkpoint bilgilerini al
                mahkeme_checkpoint = mahkemeler_checkpoint.get(checkpoint_prefix, {})
                sonkarar_id = mahkeme_checkpoint.get('sonkarar', None)
                mahkeme_last_page = mahkeme_checkpoint.get('last_page', 1)

                # Emergency checkpoint verilerini güncelle
                emergency_checkpoint_data.update({
                    'current_mahkeme_index': mahkeme_index,
                    'current_mahkeme_name': mahkeme_name,
                    'current_checkpoint_prefix': checkpoint_prefix,
                    'checkpoint_prefix': checkpoint_prefix,
                    'last_page': mahkeme_last_page,
                    'total_saved': total_saved[0] if isinstance(total_saved, list) else total_saved,
                    'total_processed': total_processed
                })
                
                # Checkpoint'ten devam et - her zaman checkpoint'teki sayfadan başla
                start_page = mahkeme_last_page if mahkeme_last_page > 1 else 1
                if start_page > 1:
                    print(f"📌 Kaldığı yerden devam ediliyor: Sayfa {start_page}")
                else:
                    print(f"📌 Yeni mahkeme başlatılıyor, sayfa {start_page}'den başlanıyor...")
                
                # Ana indirme döngüsüne geç
                query = "karar"  # Arama kelimesi her zaman "karar"
                page = start_page
                page_size = 10  # Sayfa başına sonuç sayısı
                max_results = None  # Limit yok
                empty_page_count = 0  # Üst üste boş sayfa sayacı
                last_save_time = time.time()  # Son toplu kayıt zamanı
                page_retry_count = {}  # Sayfa başına deneme sayacı (sadece log için, limit yok)

                # İlk sayfadan toplam karar sayısını al ve max_page hesapla
                max_page = None
                try:
                    initial_response = scraper.get_search_results(query=query, page=1, page_size=page_size, mahkeme_info=mahkeme)
                    if initial_response:
                        page_results, records_total, records_filtered = scraper.parse_results(initial_response)
                        if records_filtered and records_filtered > 0:
                            import math
                            max_page = math.ceil(records_filtered / page_size)
                            print(f"  📊 Bu mahkeme için toplam {records_filtered} karar, max_page = {max_page}")
                        else:
                            print(f"  ⚠ İlk sayfa boş, max_page hesaplanamadı")
                    else:
                        print(f"  ⚠ İlk sayfa alınamadı, max_page hesaplanamadı")
                except Exception as e:
                    print(f"  ⚠ Max_page hesaplama hatası: {e}")

                # Checkpoint last_page ile max_page karşılaştırması
                if max_page:
                    print(f"  🔍 Checkpoint kontrolü: last_page ({mahkeme_last_page}) vs max_page ({max_page})")
                    if mahkeme_last_page >= max_page:
                        print(f"  ✅ Mahkeme tamamlanmış (last_page {mahkeme_last_page} >= max_page {max_page}), bir sonraki mahkemeye geçiliyor")
                        continue
                    else:
                        print(f"  🔄 Mahkeme devam ediyor (last_page {mahkeme_last_page} < max_page {max_page})")
                else:
                    print(f"  ⚠ Max_page hesaplanamadı, checkpoint kontrolü yapılamadı")
                
                # Mahkeme başında karar sayısını al (yedek kontrolü için)
                initial_decision_count = 0
                try:
                    current_db_path = scraper.get_db_path({'metadata': {'daire': mahkeme_name}})
                    temp_db_path = scraper.get_temp_db_path(current_db_path)
                    if temp_db_path.exists():
                        import sqlite3
                        conn = sqlite3.connect(str(temp_db_path), timeout=5.0)
                        cursor = conn.cursor()
                        cursor.execute("SELECT COUNT(*) FROM decisions")
                        initial_decision_count = cursor.fetchone()[0]
                        conn.close()
                except Exception as e:
                    # Hata durumunda 0 olarak devam et
                    initial_decision_count = 0
                
                print(f"\n📥 Sonuçlar alınıyor... (Sayfa {start_page}'den başlanıyor)")
                
                # Ana indirme döngüsü - boş sayfa gelene kadar devam et
                should_stop = False  # Bozuk veritabanı kontrolü için flag (ana döngü seviyesinde)
                sayfa_bitis_kontrolu = False  # Sayfa bitiş kontrolü flag'i
                max_page_calculated = None  # Hesaplanan maksimum sayfa sayısı
                while True:
                    # Max_page kontrolü (response'tan hesaplanan)
                    if max_page is not None and page > max_page:
                        print(f"  ✅ Sayfa {page} > max_page {max_page}, mahkeme tamamlandı")
                        sayfa_bitis_kontrolu = True
                        break  # Döngüden çık, bir sonraki mahkemeye geç

                    # Önceki başarılı sayfalardan hesaplanan maksimum sayfayı kontrol et
                    if max_page_calculated is not None and page > max_page_calculated:
                        print(f"  ✅ Tüm sayfalar işlendi (maksimum sayfa: {max_page_calculated}, şu anki sayfa: {page}), mahkeme tamamlandı")
                        sayfa_bitis_kontrolu = True
                        break  # Döngüden çık, bir sonraki mahkemeye geç

                    # Sayfa bilgilerini göster
                    print(f"\n📄 Sayfa {page} işleniyor...")

                    # Emergency checkpoint'i güncelle
                    emergency_checkpoint_data['last_page'] = page

                    # Debug: Sayfa numarasını kontrol et
                    print(f"  🔍 Debug: API'ye gönderilen sayfa numarası: {page}")

                    # Sayfa sonuçlarını al
                    json_response = scraper.get_search_results(query, page=page, page_size=page_size, mahkeme_info=mahkeme)
                    
                    if not json_response:
                        page_retry_count[page] = page_retry_count.get(page, 0) + 1
                        current_retry = page_retry_count[page]

                        print(f"  ⚠ Sayfa {page} alınamadı veya boş döndü (null veya captcha olabilir) [Deneme {current_retry}]")
                        print(f"  ⏸️  10 saniye bekleniyor (bekleyen kararlar kaydediliyor), sonra tekrar denenecek...")
                        # Timeout bekleme sırasında biriktirilen kararları da kaydet
                        if collected_decisions:
                            scraper.pending_saves.extend(collected_decisions)
                            collected_decisions.clear()

                        scraper.wait_with_save(10, total_saved=total_saved)

                        # Session'ı yeniden başlat
                        scraper.reset_session()

                        print(f"  🔄 Sayfa {page} tekrar deneniyor...")
                        # Aynı sayfayı tekrar dene, bir sonraki sayfaya geçme
                        # max_page_calculated değeri varsa bunu aşmayacak şekilde sonsuz retry yapabiliriz
                        continue
                    
                    # Parse et
                    page_results, records_total, records_filtered = scraper.parse_results(json_response)
                    
                    # Toplam karar sayısını göster
                    if page == start_page:
                        print(f"  📊 Toplam karar sayısı: recordsTotal={records_total}, recordsFiltered={records_filtered}")
                    
                    # Debug: API'den dönen sonuç sayısını kontrol et
                    if page == start_page or (page - start_page) % 10 == 0:
                        print(f"  🔍 Debug: pageSize={page_size}, API'den dönen sonuç sayısı={len(page_results)}, recordsTotal={records_total}, recordsFiltered={records_filtered}")
                    
                    # ÖNEMLİ: Sayfa bitiş kontrolünü KARARLAR İŞLENDİKTEN SONRA yapacağız
                    # Şimdilik sadece records_filtered geçersizse retry yap
                    if records_filtered is None or records_filtered <= 0:
                        # Önceki başarılı sayfadan gelen records_filtered değerini kullan
                        # Eğer hiç başarılı sayfa yoksa, bu sayfayı tekrar dene (geçici hata olabilir)
                        page_retry_count[page] = page_retry_count.get(page, 0) + 1
                        current_retry = page_retry_count[page]

                        print(f"  ⚠ Sayfa {page}: recordsFiltered geçersiz (None veya 0), bu sayfa tekrar deneniyor [Deneme {current_retry}]")
                        print(f"  ⏸️  10 saniye bekleniyor (bekleyen kararlar kaydediliyor), sonra tekrar denenecek...")
                        scraper.wait_with_save(10, total_saved=total_saved)
                        scraper.reset_session()
                        print(f"  🔄 Sayfa {page} tekrar deneniyor...")
                        continue  # Bu sayfayı tekrar dene, bir sonraki sayfaya geçme
                    
                    # Mükerrerlik kontrolü kaldırıldı - sadece bir sayfadaki tüm kararlar cache'de olsa bile daha fazla sayfa olabilir
                    
                    if not page_results:
                        page_retry_count[page] = page_retry_count.get(page, 0) + 1
                        current_retry = page_retry_count[page]

                        print(f"  ⚠ Sayfa {page}'de sonuç yok (null veya captcha olabilir) [Deneme {current_retry}]")
                        print(f"  ⏸️  10 saniye bekleniyor (bekleyen kararlar kaydediliyor), sonra tekrar denenecek...")
                        # Timeout bekleme sırasında biriktirilen kararları da kaydet
                        if collected_decisions:
                            scraper.pending_saves.extend(collected_decisions)
                            collected_decisions.clear()

                        scraper.wait_with_save(10, total_saved=total_saved)

                        # Session'ı yeniden başlat
                        scraper.reset_session()

                        print(f"  🔄 Sayfa {page} tekrar deneniyor...")
                        # Aynı sayfayı tekrar dene, bir sonraki sayfaya geçme
                        continue
                    
                    # Başarılı oldu, sayacı temizle
                    page_retry_count.pop(page, None)

                    print(f"  ✓ Sayfa {page}: {len(page_results)} sonuç bulundu")

                    # Başarılı bir sayfa varsa, maksimum sayfa sayısını hesapla ve kaydet
                    # Bu değeri sonraki sayfalar için kullanacağız
                    if records_filtered is not None and records_filtered > 0 and page_size > 0:
                        import math
                        calculated_max_page = math.ceil(records_filtered / page_size)
                        if max_page_calculated is None or calculated_max_page != max_page_calculated:
                            max_page_calculated = calculated_max_page
                            print(f"  📊 Maksimum sayfa sayısı hesaplandı: {max_page_calculated} (recordsFiltered: {records_filtered}, pageSize: {page_size})")
                    
                    # Mahkeme eşleştirme kontrolü (sadece ilk denemede)
                    page_mahkeme_retry_key = f"{page}_mahkeme_retry"
                    if page_mahkeme_retry_key not in page_retry_count:  # İlk deneme
                        if page_results and mahkeme_name:
                            # Sayfadaki kararların mahkeme eşleşmesini kontrol et
                            mismatched_count = 0
                            for r in page_results:
                                result_daire = r.get('daire', '')
                                if result_daire:
                                    # Basit string eşleştirme (büyük/küçük harf duyarsız, boşlukları normalize et)
                                    result_daire_normalized = result_daire.lower().strip().replace(' ', '').replace('.', '')
                                    mahkeme_name_normalized = mahkeme_name.lower().strip().replace(' ', '').replace('.', '')
                                    
                                    # Eşleşmiyor mu kontrol et
                                    if result_daire_normalized not in mahkeme_name_normalized and mahkeme_name_normalized not in result_daire_normalized:
                                        # Daha esnek kontrol: sayıları ve "hukuk"/"ceza" kelimelerini kontrol et
                                        result_numbers = re.findall(r'\d+', result_daire_normalized)
                                        mahkeme_numbers = re.findall(r'\d+', mahkeme_name_normalized)
                                        
                                        if result_numbers != mahkeme_numbers:  # Sayılar eşleşmiyorsa farklı mahkeme
                                            mismatched_count += 1
                            
                            # Eğer %50'den fazla yanlış mahkeme varsa sayfayı tekrar dene
                            if len(page_results) > 0 and mismatched_count > len(page_results) * 0.5:
                                print(f"  ⚠ Sayfa {page}: {mismatched_count}/{len(page_results)} karar farklı mahkemeye ait, sayfa tekrar deneniyor...")
                                page_retry_count[page_mahkeme_retry_key] = 1
                                # Timeout bekleme sırasında biriktirilen kararları da kaydet
                                if collected_decisions:
                                    scraper.pending_saves.extend(collected_decisions)
                                    collected_decisions.clear()

                                scraper.wait_with_save(5, total_saved=total_saved)
                                scraper.reset_session()
                                print(f"  🔄 Sayfa {page} tekrar deneniyor (mahkeme eşleşmesi için)...")
                                continue  # Sayfayı tekrar dene
                            elif mismatched_count > 0:
                                print(f"  ℹ️  Sayfa {page}: {mismatched_count}/{len(page_results)} karar farklı mahkemeye ait (devam ediliyor)")
                        else:
                            # İlk deneme işaretlendi
                            page_retry_count[page_mahkeme_retry_key] = 0
                    else:
                        # İkinci deneme - mahkeme kontrolü yapma, ne gelirse gelsin kaydet
                        print(f"  ℹ️  Sayfa {page}: İkinci deneme, mahkeme kontrolü yapılmıyor (tüm kararlar kaydedilecek)")
                    
                    # Üst üste boş sayfa kontrolü kaldırıldı - geçici hatalarda denemeye devam edilecek
                    # empty_page_count artık kullanılmıyor ama değişken tanımlı kalıyor (geriye dönük uyumluluk için)
                    
                    # Sayfa bitiş kontrolü: recordsFiltered ve page_size kullanarak maksimum sayfa sayısını hesapla
                    # ÖNEMLİ: recordsFiltered=16 ve pageSize=10 ise, maksimum 2 sayfa olmalı (ceil(16/10)=2)
                    # 3. sayfaya geçmemeli!
                    # Eğer records_filtered None veya 0 ise, tekrar deneme yapılacak (geçici hata olabilir)
                    if records_filtered is None or records_filtered <= 0:
                        # Geçici hata olabilir, tekrar dene (ilk sayfa dahil)
                        print(f"  ⚠ Sayfa {page}: recordsFiltered geçersiz (None veya 0), tekrar deneniyor...")
                        page_retry_count[page] = page_retry_count.get(page, 0) + 1
                        current_retry = page_retry_count[page]
                        print(f"  ⏸️  10 saniye bekleniyor (bekleyen kararlar kaydediliyor), sonra tekrar denenecek... [Deneme {current_retry}]")
                        scraper.wait_with_save(10, total_saved=total_saved)
                        scraper.reset_session()
                        print(f"  🔄 Sayfa {page} tekrar deneniyor...")
                        continue  # Bu sayfayı tekrar dene, bir sonraki sayfaya geçme
                    
                    # records_filtered geçerli, sayfa bitiş kontrolünü yap
                    if page_size > 0:
                        import math
                        max_page = math.ceil(records_filtered / page_size)
                        # Eğer şu anki sayfa maksimum sayfadan büyükse dur
                        if page > max_page:
                            print(f"  ✅ Tüm sayfalar işlendi (recordsFiltered: {records_filtered}, pageSize: {page_size}, Maksimum sayfa: {max_page}, Şu anki sayfa: {page}), mahkeme tamamlandı")
                            sayfa_bitis_kontrolu = True
                            break  # Döngüden çık, bir sonraki mahkemeye geç
                        # Eğer şu anki sayfa maksimum sayfaya eşitse ve sonuç yoksa da dur
                        if page == max_page and len(page_results) == 0:
                            print(f"  ✅ Son sayfa ({max_page}) boş (recordsFiltered: {records_filtered}), mahkeme tamamlandı")
                            sayfa_bitis_kontrolu = True
                            break  # Döngüden çık, bir sonraki mahkemeye geç
                    
                    # Mükerrerlik kontrolü kaldırıldı - sadece bir sayfadaki tüm kararlar cache'de olsa bile daha fazla sayfa olabilir
                    
                    # Kararları indir
                    # Önce mevcut olanları filtrele (batch kontrol - tüm URL'leri tek sorguda kontrol et)
                    print(f"  🔍 {len(page_results)} karar batch kontrol ile kontrol ediliyor...")
                    results_to_download = []

                    # completed_count'ı dış kapsamda initialize et
                    completed_count = 0
                    
                    # Batch kontrol için URL'leri ve db_path'i hazırla
                    if page_results:
                        # İlk karardan db_path'i al
                        first_result = page_results[0]
                        try:
                            daire = first_result.get('daire', '')
                            if daire:
                                temp_decision_data = {'metadata': {'daire': daire}}
                                db_path = scraper.get_db_path(temp_decision_data)
                                
                                # Tüm URL'leri topla
                                urls_to_check = [r['url'] for r in page_results if r.get('url')]
                                
                                # Batch kontrol yap
                                url_exists_map = scraper.check_urls_in_db_batch(urls_to_check, db_path)
                                
                                # Sonuçları filtrele
                                for r in page_results:
                                    if max_results and total_processed >= max_results:
                                        break
                                    
                                    url = r.get('url', '')
                                    if url and url_exists_map.get(url, False):
                                        print(f"  ⏭️  Zaten mevcut (batch kontrol): {r.get('title', '')[:50]}...")
                                        total_processed += 1
                                        completed_count += 1  # Batch kontrol olumlu sonuçları da başarılı say
                                        import sys
                                        sys.stdout.write(f"  🔍 DEBUG: completed_count = {completed_count} (batch kontrol sonrası)\n")
                                        sys.stdout.flush()
                                    else:
                                        results_to_download.append(r)
                            else:
                                # Daire bilgisi yoksa, tüm kararları indir
                                results_to_download = page_results
                        except Exception as e:
                            with scraper.print_lock:
                                print(f"  ⚠ Batch kontrol hatası: {e}, tüm kararlar indirilecek")
                            results_to_download = page_results
                    else:
                        results_to_download = []
                    
                    # Paralel indirme
                    if results_to_download:
                        print(f"  🔄 {len(results_to_download)} karar paralel olarak indiriliyor ({scraper.download_workers} worker ile)...")
                        
                        # Thread-safe sayaçlar için lock
                        process_lock = threading.Lock()
                        # completed_count = 0  # ← Batch kontrol sonrası değerini koru!
                        should_stop = False  # Sayfa bitiş kontrolü için flag

                        # Sayfa sonunda toplu kaydetmek için kararları biriktir
                        collected_decisions = []
                        
                        def download_and_save(result):
                            """Paralel indirme fonksiyonu - kararları biriktirir"""
                            nonlocal completed_count, should_stop, total_processed, total_saved, sonkarar_id, checkpoint_prefix, mahkemeler_checkpoint, mahkeme_index, mahkeme_name, page, records_filtered, page_size, checkpoint_file, temp_checkpoint, start_time, last_1000_time, collected_decisions
                            
                            # Sayfa bitiş kontrolü - eğer durdurulması gerekiyorsa None döndür
                            if should_stop:
                                return None
                            
                            # Rate limit kontrolü - eğer rate limit algılandıysa tüm worker'ları durdur
                            with scraper.rate_limit_lock:
                                if scraper.rate_limit_detected:
                                    with process_lock:
                                        should_stop = True
                                    return None
                            
                            try:
                                decision_detail = scraper.get_decision_detail(result['url'])
                                
                                # Rate limit kontrolü (get_decision_detail sonrası)
                                with scraper.rate_limit_lock:
                                    if scraper.rate_limit_detected:
                                        with process_lock:
                                            should_stop = True
                                        return None
                            except Exception as e:
                                with scraper.print_lock:
                                    print(f"  ✗ İndirme hatası: {e}")
                                with process_lock:
                                    total_processed += 1
                                return None
                            
                            # None döndüyse (captcha veya hata) - atlanan kararlar listesine ekle
                            if decision_detail is None:
                                skipped_info = {
                                    'url': result['url'],
                                    'title': result.get('title', ''),
                                    'daire': result.get('daire', ''),
                                    'esasNo': result.get('esasNo', ''),
                                    'kararNo': result.get('kararNo', ''),
                                    'kararTarihi': result.get('kararTarihi', ''),
                                    'durum': 'captcha_veya_hata'
                                }
                                with process_lock:
                                    if skipped_info not in scraper.skipped_decisions:
                                        scraper.skipped_decisions.append(skipped_info)
                                    total_processed += 1
                                    
                                    # Hata durumunda sayfa bitiş kontrolü yap
                                    if records_filtered and records_filtered > 0 and page_size > 0:
                                        import math
                                        max_page = math.ceil(records_filtered / page_size)
                                        if page >= max_page:
                                            with scraper.print_lock:
                                                print(f"  ⚠ Sayfa {page} maksimum sayfaya ulaştı ({max_page}) ve tüm kararlar hata veriyor, mahkeme tamamlandı")
                                            should_stop = True
                                    elif page > 50:
                                        with scraper.print_lock:
                                            print(f"  ⚠ Sayfa {page} çok büyük ve kararlar hata veriyor (muhtemelen sayfa bitiş kontrolü çalışmadı), mahkeme atlanıyor")
                                        should_stop = True
                                return None
                            
                            # Başarılı indirme - completed_count artır
                            with process_lock:
                                completed_count += 1
                            
                            # Mahkeme eşleştirme kontrolü (karar indirildikten sonra)
                            # Karar içeriğinden mahkeme bilgisini çıkar
                            content = decision_detail.get('content', '')
                            title = decision_detail.get('title', '')
                            
                            # İçerik ve başlıktan mahkeme adını çıkar
                            detected_daire = None
                            if content:
                                # Yargıtay formatı: "T.C. YARGITAY 1. HUKUK DAİRESİ"
                                yargitay_match = re.search(r'YARGITAY\s+(\d+\.?\s*(?:HUKUK|CEZA)\s+DAİRESİ)', content, re.IGNORECASE)
                                if yargitay_match:
                                    detected_daire = yargitay_match.group(1).strip()
                                else:
                                    # Danıştay formatı: "T.C. DANIŞTAY 2. DAİRE"
                                    danistay_match = re.search(r'DANIŞTAY\s+(\d+\.?\s*DAİRE)', content, re.IGNORECASE)
                                    if danistay_match:
                                        detected_daire = danistay_match.group(1).strip()
                                    else:
                                        # BAM formatı: "İSTANBUL BÖLGE ADLİYE MAHKEMESİ 13. HUKUK DAİRESİ"
                                        bam_match = re.search(r'BÖLGE\s+ADLİYE\s+MAHKEMESİ\s+(\d+\.?\s*HUKUK\s+DAİRESİ)', content, re.IGNORECASE)
                                        if bam_match:
                                            detected_daire = bam_match.group(1).strip()
                            
                            # Kararın kaydedileceği veritabanının mahkemesini bul
                            # Önce decision_detail'e detected_daire'i ekle (eğer varsa)
                            if detected_daire:
                                if 'metadata' not in decision_detail:
                                    decision_detail['metadata'] = {}
                                decision_detail['metadata']['daire'] = detected_daire
                                decision_detail['daire'] = detected_daire
                            
                            # Veritabanı path'ini al (bu kararın hangi veritabanına kaydedileceğini gösterir)
                            db_path = scraper.get_db_path(decision_detail)
                            
                            # Path'ten mahkeme adını çıkar
                            # Örnek: "C:\Users\HP\Desktop\adalet\Yargıtay\1. Hukuk Dairesi\decisions.db" -> "1. Hukuk Dairesi"
                            db_path_obj = Path(db_path)
                            expected_daire_from_path = db_path_obj.parent.name  # Klasör adı = mahkeme adı
                            
                            mahkeme_retry_count = 0
                            max_mahkeme_retries = 2
                            
                            # Mahkeme eşleşmesini kontrol et
                            if detected_daire and expected_daire_from_path:
                                # Normalize et (büyük/küçük harf duyarsız, boşlukları normalize et)
                                detected_normalized = detected_daire.lower().strip().replace(' ', '').replace('.', '')
                                expected_normalized = expected_daire_from_path.lower().strip().replace(' ', '').replace('.', '')
                                
                                # Eşleşmiyor mu kontrol et
                                if (detected_normalized not in expected_normalized and expected_normalized not in detected_normalized):
                                    # Daha esnek kontrol: sayıları kontrol et
                                    detected_numbers = re.findall(r'\d+', detected_normalized)
                                    expected_numbers = re.findall(r'\d+', expected_normalized)
                                    
                                    if detected_numbers != expected_numbers:  # Sayılar eşleşmiyorsa farklı mahkeme
                                        # Retry yap
                                        while mahkeme_retry_count < max_mahkeme_retries:
                                            mahkeme_retry_count += 1
                                            with scraper.print_lock:
                                                print(f"  ⚠ Mahkeme eşleşmedi: Beklenen (veritabanı): {expected_daire_from_path}, Bulunan (karar içeriği): {detected_daire}")
                                                print(f"  🔄 Karar tekrar indiriliyor (mahkeme kontrolü - Deneme {mahkeme_retry_count}/{max_mahkeme_retries})...")
                                            
                                            # 2 saniye bekle
                                            time.sleep(2)
                                            
                                            # Kararı tekrar indir
                                            try:
                                                decision_detail = scraper.get_decision_detail(result['url'])
                                                if decision_detail is None:
                                                    # İndirme başarısız, retry yapma
                                                    break
                                                
                                                # Tekrar mahkeme kontrolü yap
                                                content = decision_detail.get('content', '')
                                                if content:
                                                    yargitay_match = re.search(r'YARGITAY\s+(\d+\.?\s*(?:HUKUK|CEZA)\s+DAİRESİ)', content, re.IGNORECASE)
                                                    if yargitay_match:
                                                        detected_daire = yargitay_match.group(1).strip()
                                                    else:
                                                        danistay_match = re.search(r'DANIŞTAY\s+(\d+\.?\s*DAİRE)', content, re.IGNORECASE)
                                                        if danistay_match:
                                                            detected_daire = danistay_match.group(1).strip()
                                                        else:
                                                            bam_match = re.search(r'BÖLGE\s+ADLİYE\s+MAHKEMESİ\s+(\d+\.?\s*HUKUK\s+DAİRESİ)', content, re.IGNORECASE)
                                                            if bam_match:
                                                                detected_daire = bam_match.group(1).strip()
                                                
                                                if detected_daire:
                                                    # detected_daire'i decision_detail'e ekle
                                                    if 'metadata' not in decision_detail:
                                                        decision_detail['metadata'] = {}
                                                    decision_detail['metadata']['daire'] = detected_daire
                                                    decision_detail['daire'] = detected_daire
                                                    
                                                    # Veritabanı path'ini tekrar hesapla
                                                    db_path_retry = scraper.get_db_path(decision_detail)
                                                    db_path_obj_retry = Path(db_path_retry)
                                                    expected_daire_from_path_retry = db_path_obj_retry.parent.name
                                                    
                                                    detected_normalized = detected_daire.lower().strip().replace(' ', '').replace('.', '')
                                                    expected_normalized_retry = expected_daire_from_path_retry.lower().strip().replace(' ', '').replace('.', '')
                                                    detected_numbers = re.findall(r'\d+', detected_normalized)
                                                    expected_numbers_retry = re.findall(r'\d+', expected_normalized_retry)
                                                    
                                                    # Eşleşiyor mu kontrol et
                                                    if (detected_normalized in expected_normalized_retry or expected_normalized_retry in detected_normalized or
                                                        detected_numbers == expected_numbers_retry):
                                                        # Eşleşti, retry başarılı
                                                        with scraper.print_lock:
                                                            print(f"  ✅ Mahkeme eşleşti (retry başarılı): {detected_daire}")
                                                        break
                                            except Exception as retry_error:
                                                with scraper.print_lock:
                                                    print(f"  ✗ Retry hatası: {retry_error}")
                                                break
                                        
                                        # 2 retry sonrası hala eşleşmiyorsa, yine de kaydet ama uyarı ver
                                        if mahkeme_retry_count >= max_mahkeme_retries:
                                            with scraper.print_lock:
                                                print(f"  ⚠ Mahkeme eşleşmedi (2 retry sonrası): Beklenen (veritabanı): {expected_daire_from_path}, Bulunan (karar içeriği): {detected_daire if detected_daire else 'Bulunamadı'}")
                                                print(f"  ℹ️  Karar yine de kaydedilecek (farklı mahkeme)")
                            
                            # Kaydet - retry mekanizması ile
                            # result içindeki mahkeme bilgilerini decision_detail'e ekle
                            if 'metadata' not in decision_detail:
                                decision_detail['metadata'] = {}
                            # result'tan gelen daire bilgisini decision_detail'e ekle
                            if result.get('daire'):
                                decision_detail['metadata']['daire'] = result.get('daire')
                                decision_detail['daire'] = result.get('daire')
                            # Diğer bilgileri de ekle
                            if result.get('esasNo'):
                                decision_detail['metadata']['esasNo'] = result.get('esasNo')
                            if result.get('kararNo'):
                                decision_detail['metadata']['kararNo'] = result.get('kararNo')
                            if result.get('kararTarihi'):
                                decision_detail['metadata']['kararTarihi'] = result.get('kararTarihi')
                            
                            # Kararı toplu kaydetme için biriktir (sayfa sonunda kaydedilecek)
                            url_to_save = decision_detail.get('url') or result.get('url', '')
                            with process_lock:
                                collected_decisions.append((decision_detail, url_to_save))

                            # Checkpoint güncelleme (son karar ID'si için)
                            current_decision_id = result.get('id', '')
                            if current_decision_id:
                                sonkarar_id = current_decision_id
                                # Checkpoint'teki mahkemeler dict'ini güncelle
                                if checkpoint_prefix not in mahkemeler_checkpoint:
                                    mahkemeler_checkpoint[checkpoint_prefix] = {}
                                mahkemeler_checkpoint[checkpoint_prefix]['sonkarar'] = sonkarar_id
                                mahkemeler_checkpoint[checkpoint_prefix]['last_page'] = max(1, page - 21)  # 20 sayfa geriye al (güvenlik için)

                            # Sayfa sonunda toplu kaydedilecek
                            
                            with process_lock:
                                total_processed += 1
                                current_processed = total_processed
                            
                            # Her 10000 kararda bir checkpoint kaydet ve pCloud'a yükle
                            if current_processed % 10000 == 0:
                                # Önce dirty databases'leri pCloud'a yükle - ŞİMDİLİK DEVRE DIŞI
                                # if scraper.pcloud_enabled:
                                #     with scraper.print_lock:
                                #         print(f"  💾 {current_processed} karar işlendi, dirty databases pCloud'a yükleniyor...")
                                #     scraper.upload_dirty_databases()
                                
                                # Checkpoint kaydet
                                with process_lock:
                                    checkpoint_data = {
                                        'current_mahkeme_index': mahkeme_index,
                                        'current_mahkeme_name': mahkeme_name,
                                        'current_checkpoint_prefix': checkpoint_prefix,
                                        'last_page': page,
                                        'total_saved': total_saved[0],
                                        'total_processed': current_processed,
                                        'skipped_decisions': scraper.skipped_decisions[-1000:] if len(scraper.skipped_decisions) > 1000 else scraper.skipped_decisions,  # Son 1000
                                        'skipped_pages': scraper.skipped_pages,
                                        'failed_save_decisions': scraper.failed_save_decisions[-1000:] if len(scraper.failed_save_decisions) > 1000 else scraper.failed_save_decisions,  # Son 1000
                                        'corrupted_db_files': scraper.corrupted_db_files,
                                        'mahkemeler': mahkemeler_checkpoint
                                        # url_cache artık checkpoint'e kaydedilmiyor - her kurul/daire başında pCloud'dan çekiliyor
                                    }
                                checkpoint_name = "adaletcheckpoint.json"
                                temp_checkpoint.parent.mkdir(parents=True, exist_ok=True)
                                with open(checkpoint_file, 'w', encoding='utf-8') as f:
                                    json.dump(checkpoint_data, f, ensure_ascii=False, indent=2)
                                
                                # pCloud'a yükle - ŞİMDİLİK DEVRE DIŞI
                                # if scraper.pcloud_enabled:
                                #     checkpoint_path = f"{scraper.checkpoint_path}/{checkpoint_name}"
                                #     with scraper.pcloud_lock:
                                #         scraper.pcloud_upload_file(temp_checkpoint, checkpoint_path)
                            
                            return decision_detail
                        
                        # ThreadPoolExecutor ile paralel indirme
                        executor = ThreadPoolExecutor(max_workers=scraper.download_workers)
                        try:
                            # Tüm görevleri gönder
                            future_to_result = {executor.submit(download_and_save, result): result for result in results_to_download}
                            
                            # Sonuçları bekle ve işle
                            for future in as_completed(future_to_result):
                                if should_stop:
                                    # Kalan görevleri iptal et
                                    for f in future_to_result:
                                        f.cancel()
                                    break
                                try:
                                    future.result()
                                except Exception as e:
                                    with scraper.print_lock:
                                        print(f"  ✗ Paralel indirme hatası: {e}")
                        finally:
                            # Rate limit durumunda veya should_stop durumunda executor'ı hızlı kapat
                            if should_stop:
                                # Tüm kalan görevleri iptal et
                                for f in future_to_result:
                                    f.cancel()
                                # Executor'ı kapat - wait=False ile thread'lerin tamamlanmasını bekleme
                                executor.shutdown(wait=False)
                            else:
                                # Normal durumda düzgün kapat
                                executor.shutdown(wait=True)

                        # Paralel indirme tamamlandı - biriktirilen kararları toplu kaydet
                        if collected_decisions:
                            batch_save_start = time.time()
                            saved_count = scraper.save_pending_batch(collected_decisions, total_saved=total_saved)

                            # Kaydetme süresini logla
                            batch_save_time = time.time() - batch_save_start
                            with scraper.print_lock:
                                print(f"  💾 Sayfa {page}: {saved_count} karar toplu kaydedildi ({batch_save_time:.2f} saniye)")

                            # collected_decisions'ı temizle
                            collected_decisions.clear()

                        # Sayfa başarı durumunu kontrol et
                        # Başarılı karar sayısı kontrolü (max 3 deneme)
                        import sys
                        sys.stdout.write(f"  🔍 DEBUG: Sayfa başarı kontrolü - completed_count = {completed_count}, len(results_to_download) = {len(results_to_download)}\n")
                        sys.stdout.flush()
                        current_page_retry = page_retry_count.get(page, 0)

                        if len(results_to_download) > 0:
                            if completed_count >= 8:
                                # En az 8 karar başarılı, sayfa başarılı kabul edilsin
                                page_retry_count.pop(page, None)  # Retry counter'ı resetle
                                with scraper.print_lock:
                                    print(f"  ✅ Sayfa {page}: {completed_count}/{len(results_to_download)} karar başarılı, devam ediliyor")
                            elif current_page_retry < 2:  # Max 2 retry (toplam 3 deneme)
                                # Sayfayı tekrar dene
                                page_retry_count[page] = current_page_retry + 1
                                with scraper.print_lock:
                                    print(f"  ⚠ Sayfa {page}: {completed_count}/{len(results_to_download)} karar başarılı, tekrar deneniyor ({current_page_retry + 1}/3)...")
                                # Kısa bir bekleme sonrası aynı sayfayı tekrar dene
                                # Timeout bekleme sırasında biriktirilen kararları da kaydet
                                if collected_decisions:
                                    scraper.pending_saves.extend(collected_decisions)
                                    collected_decisions.clear()

                                scraper.wait_with_save(5, total_saved=total_saved)
                                scraper.reset_session()
                                continue  # Aynı sayfayı tekrar dene, bir sonraki sayfaya geçme
                            else:
                                # Retry'lar tükendi, sayfayı atla
                                page_retry_count.pop(page, None)  # Retry counter'ı resetle
                                with scraper.print_lock:
                                    print(f"  ⚠ Sayfa {page}: 3 denemeden sonra hala {completed_count}/{len(results_to_download)} karar başarılı, sayfa atlanıyor")
                                # Sayfa atlandı, bir sonraki sayfaya geç
                        
                        print(f"  ✅ {completed_count} karar işlendi")
                    
                    # Bir sonraki sayfaya geçmeden önce sayfa bitiş kontrolü yap
                    # ÖNEMLİ: Bu kontrol KARARLAR İŞLENDİKTEN SONRA yapılıyor
                    # Eğer maksimum sayfaya ulaşıldıysa dur
                    # Eğer records_filtered None veya 0 ise, sayfa numarası çok büyükse dur
                    sayfa_bitis_kontrolu = False
                    if records_filtered is None or records_filtered <= 0:
                        # Sayfa numarası çok büyükse dur (güvenlik kontrolü) - ama önce tekrar dene
                        if page > 200:  # 100'den 200'e çıkarıldı (geçici hatalar için daha fazla tolerans)
                            print(f"  ⚠ Sayfa numarası çok büyük ({page}) ve recordsFiltered geçersiz")
                            sayfa_bitis_kontrolu = True
                    elif page_size > 0:
                        import math
                        max_page = math.ceil(records_filtered / page_size)
                        
                        # Debug: Sayfa bitiş kontrolü bilgilerini göster
                        if page % 50 == 0 or page == start_page:
                            print(f"  🔍 Sayfa bitiş kontrolü: page={page}, max_page={max_page}, records_filtered={records_filtered}, page_size={page_size}")
                        
                        if page == max_page:
                            # Son sayfadayız, tüm kararların kaydedilip kaydedilmediğini kontrol et (batch kontrol)
                            all_saved = True
                            if page_results:
                                try:
                                    # İlk karardan db_path'i al
                                    first_result = page_results[0]
                                    daire = first_result.get('daire', '')
                                    if daire:
                                        temp_decision_data = {'metadata': {'daire': daire}}
                                        db_path = scraper.get_db_path(temp_decision_data)
                                        
                                        # Tüm URL'leri topla
                                        urls_to_check = [r['url'] for r in page_results if r.get('url')]
                                        
                                        # Batch kontrol yap
                                        url_exists_map = scraper.check_urls_in_db_batch(urls_to_check, db_path)
                                        
                                        # Tüm URL'ler mevcut mu kontrol et
                                        for r in page_results:
                                            url = r.get('url', '')
                                            if url and not url_exists_map.get(url, False):
                                                all_saved = False
                                                break
                                except Exception as e:
                                    # Hata durumunda, tüm kararlar kaydedilmedi kabul et
                                    all_saved = False
                            
                            if all_saved:
                                print(f"  ✅ Son sayfa ({max_page}) işlendi ve tüm kararlar kaydedildi, mahkeme tamamlandı")
                                sayfa_bitis_kontrolu = True
                            else:
                                # Eksik kararlar var, bir sonraki sayfaya geçmeye gerek yok (zaten son sayfadayız)
                                # Ama sayfa_bitis_kontrolu = False kalacak, böylece döngü devam edecek
                                # Ancak max_page'den büyük sayfaya geçmeyeceğiz, bu yüzden break yapmalıyız
                                print(f"  ⚠ Son sayfa ({max_page}) işlendi ancak bazı kararlar kaydedilemedi (captcha/hata), mahkeme tamamlandı")
                                sayfa_bitis_kontrolu = True
                        elif page > max_page:
                            # ÖNEMLİ: Bu kontrol sadece kararlar işlendikten sonra yapılıyor
                            print(f"  ✅ Tüm sayfalar işlendi (recordsFiltered: {records_filtered}, pageSize: {page_size}, Maksimum sayfa: {max_page}, Şu anki sayfa: {page}), mahkeme tamamlandı")
                            print(f"  🔍 Debug: page > max_page kontrolü: {page} > {max_page} = {page > max_page}")
                            sayfa_bitis_kontrolu = True
                    
                    # Sayfa bitiş kontrolü geçildiyse veya bozuk veritabanı tespit edildiyse, döngüden çık
                    if sayfa_bitis_kontrolu or should_stop:
                        break
                    
                    # Bir sonraki sayfaya geç (sadece sayfa bitiş kontrolü geçilmediyse)
                    old_page = page
                    page += 1
                    print(f"  🔍 Debug: Sayfa artırıldı: {old_page} -> {page}")
                
                # Mahkeme tamamlandı veya bozuk veritabanı nedeniyle atlandı, checkpoint'i güncelle ve bir sonraki mahkemeye geç
                try:
                    # Bozuk veritabanı kontrolü - eğer bozuk veritabanı varsa mahkemeyi atla
                    if should_stop and scraper.corrupted_db_files:
                        # Mevcut mahkeme için bozuk veritabanı var mı kontrol et
                        try:
                            current_db_path = scraper.get_db_path({'metadata': {'daire': mahkeme_name}})
                            if current_db_path in scraper.corrupted_db_files:
                                with scraper.print_lock:
                                    print(f"\n⚠ {mahkeme_name} mahkemesi bozuk veritabanı nedeniyle atlandı, bir sonraki mahkemeye geçiliyor...")
                                # Mahkemeyi atla ve bir sonraki mahkemeye geç
                                continue  # Açıkça bir sonraki mahkemeye geç
                        except:
                            pass  # Hata durumunda devam et
                    
                    # Son karar ID'sini güncelle (eğer varsa)
                    if checkpoint_prefix not in mahkemeler_checkpoint:
                        mahkemeler_checkpoint[checkpoint_prefix] = {}
                    # En son kaydedilen kararın ID'sini al (eğer varsa)
                    if 'sonkarar_id' in locals() and sonkarar_id:
                        mahkemeler_checkpoint[checkpoint_prefix]['sonkarar'] = sonkarar_id
                    
                    # Mahkeme tamamlandığında last_page'i güncelle
                    # Eğer sayfa bitiş kontrolü geçildiyse, maksimum sayfayı kullan
                    if sayfa_bitis_kontrolu and records_filtered and page_size > 0:
                        import math
                        max_page_calculated = math.ceil(records_filtered / page_size)
                        # Mahkeme tamamlandı, maksimum sayfayı kaydet (güvenlik için +1 ekle)
                        mahkemeler_checkpoint[checkpoint_prefix]['last_page'] = max_page_calculated + 1
                        with scraper.print_lock:
                            print(f"  📌 Mahkeme tamamlandı, checkpoint güncellendi: last_page = {max_page_calculated + 1} (recordsFiltered: {records_filtered}, pageSize: {page_size}, max_page: {max_page_calculated})")
                    else:
                        # Normal durumda güvenlik için 20 sayfa geriye al
                        mahkemeler_checkpoint[checkpoint_prefix]['last_page'] = max(1, page - 21)
                    
                    # last_page değerini mahkemeler_checkpoint'ten al (zaten güncellendi)
                    final_last_page = mahkemeler_checkpoint[checkpoint_prefix].get('last_page', max(1, page - 21))
                    
                    checkpoint_data = {
                        'current_mahkeme_index': mahkeme_index,  # Mevcut mahkeme index'i (tamamlanan mahkeme)
                        'current_mahkeme_name': mahkeme_name,  # Mevcut mahkeme adını kaydet
                        'current_checkpoint_prefix': checkpoint_prefix,  # Mevcut checkpoint prefix'i kaydet
                        'last_page': final_last_page,  # Güncellenmiş last_page değeri
                        'total_saved': total_saved[0] if isinstance(total_saved, list) else total_saved,
                        'total_processed': total_processed,
                        'skipped_decisions': scraper.skipped_decisions,
                        'skipped_pages': scraper.skipped_pages,
                        'failed_save_decisions': scraper.failed_save_decisions,
                        'corrupted_db_files': scraper.corrupted_db_files,
                        'mahkemeler': mahkemeler_checkpoint
                        # url_cache artık checkpoint'e kaydedilmiyor - her kurul/daire başında pCloud'dan çekiliyor
                    }
                    checkpoint_name = "adaletcheckpoint.json"
                    temp_checkpoint.parent.mkdir(parents=True, exist_ok=True)
                    with open(checkpoint_file, 'w', encoding='utf-8') as f:
                        json.dump(checkpoint_data, f, ensure_ascii=False, indent=2)
                    
                    # pCloud'a yükle - ŞİMDİLİK DEVRE DIŞI
                    # if scraper.pcloud_enabled:
                    #     checkpoint_path = f"{scraper.checkpoint_path}/{checkpoint_name}"
                    #     with scraper.pcloud_lock:
                    #         scraper.pcloud_upload_file(temp_checkpoint, checkpoint_path)
                    
                    # Mahkeme tamamlandı, dirty databases'leri pCloud'a yükle ve checkpoint kaydet - ŞİMDİLİK DEVRE DIŞI
                    # if scraper.pcloud_enabled:
                    #     print(f"  💾 {mahkeme_name} tamamlandı, dirty databases pCloud'a yükleniyor...")
                    #     scraper.upload_dirty_databases()
                    
                    # Cache'i temizle (bir sonraki kurul/daire için)
                    with scraper.url_cache_lock:
                        scraper.url_cache.clear()
                    print(f"  🧹 Cache temizlendi (bir sonraki kurul/daire için)")
                    
                    # Mahkeme tamamlandığında veritabanı için yedek oluştur (sadece yeni karar eklenmişse)
                    try:
                        # Veritabanı path'ini al
                        current_db_path = scraper.get_db_path({'metadata': {'daire': mahkeme_name}})
                        temp_db_path = scraper.get_temp_db_path(current_db_path)
                        
                        # Son karar sayısını kontrol et
                        final_decision_count = 0
                        if temp_db_path.exists():
                            import sqlite3
                            conn = sqlite3.connect(str(temp_db_path), timeout=5.0)
                            cursor = conn.cursor()
                            cursor.execute("SELECT COUNT(*) FROM decisions")
                            final_decision_count = cursor.fetchone()[0]
                            conn.close()
                        
                        # Eğer yeni karar eklenmişse yedek oluştur
                        if final_decision_count > initial_decision_count:
                            # WAL checkpoint yap (açık bağlantı varsa)
                            if current_db_path in scraper.db_connections:
                                try:
                                    conn = scraper.db_connections[current_db_path]
                                    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
                                    conn.commit()
                                except:
                                    pass
                            
                            # Yedek oluştur
                            scraper.create_backup(current_db_path, temp_db_path)
                            with scraper.print_lock:
                                new_decisions = final_decision_count - initial_decision_count
                                print(f"  💾 {mahkeme_name} tamamlandı, {new_decisions} yeni karar eklendi ({initial_decision_count} -> {final_decision_count}), veritabanı yedeği oluşturuldu")
                        else:
                            with scraper.print_lock:
                                print(f"  ℹ️  {mahkeme_name} tamamlandı, yeni karar eklenmedi ({initial_decision_count} -> {final_decision_count}), yedek oluşturulmadı")
                    except Exception as backup_error:
                        with scraper.print_lock:
                            print(f"  ⚠ Mahkeme tamamlandığında yedek kontrolü hatası: {backup_error}")
                    
                    print(f"\n✅ {mahkeme_name} tamamlandı, bir sonraki mahkemeye geçiliyor...")
                except Exception as transition_error:
                    print(f"\n⚠ Mahkeme geçiş aşamasında hata oluştu: {transition_error}")
                    import traceback
                    traceback.print_exc()
                    # Hata olsa bile bir sonraki mahkemeye geçmeye çalış
                    print(f"  ⚠ Hata olsa bile bir sonraki mahkemeye geçiliyor...")
                
                # current_mahkeme_index ve start_page güncellemesi gereksiz - for döngüsü otomatik bir sonraki mahkemeye geçer
                continue  # Açıkça bir sonraki mahkemeye geç
                
            except KeyboardInterrupt:
                print("\n\n⚠ Script kullanıcı tarafından durduruldu!")
                # Queue'daki kalan kararları kaydet
                if len(scraper.pending_saves) > 0:
                    print(f"\n💾 Queue'daki kalan {len(scraper.pending_saves)} karar kaydediliyor...")
                    batch_items = scraper.pending_saves[:]
                    scraper.pending_saves.clear()
                    saved_count = scraper.save_pending_batch(batch_items)
                    if saved_count > 0:
                        print(f"  ✅ {saved_count} karar kaydedildi")
                
                # Dirty databases'leri pCloud'a yükle - ŞİMDİLİK DEVRE DIŞI
                # if scraper.pcloud_enabled:
                #     print(f"  💾 Durdurulma durumunda dirty databases pCloud'a yükleniyor...")
                #     scraper.upload_dirty_databases()
                
                # Final checkpoint kaydet
                # Mevcut mahkeme için checkpoint'i güncelle
                if 'checkpoint_prefix' in locals() and 'page' in locals():
                    if checkpoint_prefix not in mahkemeler_checkpoint:
                        mahkemeler_checkpoint[checkpoint_prefix] = {}
                    mahkemeler_checkpoint[checkpoint_prefix]['last_page'] = max(1, page - 21)  # 20 sayfa geriye al (güvenlik için)
                    if 'sonkarar' in locals() and sonkarar_id:
                        mahkemeler_checkpoint[checkpoint_prefix]['sonkarar'] = sonkarar_id
                
                checkpoint_data = {
                    'current_mahkeme_index': mahkeme_index if 'mahkeme_index' in locals() else 0,
                    'current_mahkeme_name': mahkeme_name if 'mahkeme_name' in locals() else '',
                    'current_checkpoint_prefix': checkpoint_prefix if 'checkpoint_prefix' in locals() else '',
                    'last_page': max(1, (page - 21) if 'page' in locals() else max(1, start_page - 21)),  # 20 sayfa geriye al (güvenlik için)
                    'total_saved': total_saved[0] if isinstance(total_saved, list) else total_saved,
                    'total_processed': total_processed if 'total_processed' in locals() else 0,
                    'skipped_decisions': scraper.skipped_decisions,
                    'skipped_pages': scraper.skipped_pages,
                    'failed_save_decisions': scraper.failed_save_decisions,
                    'corrupted_db_files': scraper.corrupted_db_files,
                    'mahkemeler': mahkemeler_checkpoint if 'mahkemeler_checkpoint' in locals() else {}
                    # url_cache artık checkpoint'e kaydedilmiyor - her kurul/daire başında pCloud'dan çekiliyor
                }
                checkpoint_name = "adaletcheckpoint.json"
                temp_checkpoint.parent.mkdir(parents=True, exist_ok=True)
                with open(checkpoint_file, 'w', encoding='utf-8') as f:
                    json.dump(checkpoint_data, f, ensure_ascii=False, indent=2)
                
                # Checkpoint lokal dosyaya kaydedildi
                
                print(f"\n📌 Checkpoint kaydedildi: {mahkeme_name if 'mahkeme_name' in locals() else 'Bilinmeyen'}, Sayfa {checkpoint_data['last_page']}")
                raise
            
            except Exception as e:
                print(f"\n✗ {mahkeme_name} için hata oluştu: {e}")
                import traceback
                traceback.print_exc()
                
                # Hata durumunda dirty databases'leri yükle ve checkpoint kaydet - ŞİMDİLİK DEVRE DIŞI
                try:
                    # if scraper.pcloud_enabled:
                    #     print(f"  💾 Hata durumunda dirty databases pCloud'a yükleniyor...")
                    #     scraper.upload_dirty_databases()
                    
                    # Mevcut mahkeme için checkpoint'i güncelle
                    if 'checkpoint_prefix' in locals() and 'page' in locals():
                        if checkpoint_prefix not in mahkemeler_checkpoint:
                            mahkemeler_checkpoint[checkpoint_prefix] = {}
                        mahkemeler_checkpoint[checkpoint_prefix]['last_page'] = max(1, page - 21)  # 20 sayfa geriye al (güvenlik için)
                        if 'sonkarar' in locals() and sonkarar_id:
                            mahkemeler_checkpoint[checkpoint_prefix]['sonkarar'] = sonkarar_id
                    
                    # Checkpoint kaydet
                    checkpoint_data = {
                        'current_mahkeme_index': mahkeme_index if 'mahkeme_index' in locals() else 0,
                        'current_mahkeme_name': mahkeme_name if 'mahkeme_name' in locals() else '',
                        'current_checkpoint_prefix': checkpoint_prefix if 'checkpoint_prefix' in locals() else '',
                        'last_page': max(1, (page - 21) if 'page' in locals() else max(1, start_page - 21)),
                        'total_saved': total_saved[0] if isinstance(total_saved, list) else total_saved if 'total_saved' in locals() else 0,
                        'total_processed': total_processed if 'total_processed' in locals() else 0,
                        'skipped_decisions': scraper.skipped_decisions,
                        'skipped_pages': scraper.skipped_pages,
                        'failed_save_decisions': scraper.failed_save_decisions,
                        'corrupted_db_files': scraper.corrupted_db_files,
                        'mahkemeler': mahkemeler_checkpoint if 'mahkemeler_checkpoint' in locals() else {}
                        # url_cache artık checkpoint'e kaydedilmiyor - her kurul/daire başında pCloud'dan çekiliyor
                    }
                    checkpoint_name = "adaletcheckpoint.json"
                    temp_checkpoint.parent.mkdir(parents=True, exist_ok=True)
                    with open(checkpoint_file, 'w', encoding='utf-8') as f:
                        json.dump(checkpoint_data, f, ensure_ascii=False, indent=2)
                    
                    # pCloud'a yükle - ŞİMDİLİK DEVRE DIŞI
                    # if scraper.pcloud_enabled:
                    #     checkpoint_path = f"{scraper.checkpoint_path}/{checkpoint_name}"
                    #     with scraper.pcloud_lock:
                    #         scraper.pcloud_upload_file(temp_checkpoint, checkpoint_path)
                    
                    print(f"  📌 Checkpoint kaydedildi")
                except Exception as checkpoint_error:
                    print(f"  ⚠ Checkpoint kaydetme hatası: {checkpoint_error}")
                
                # Bir sonraki mahkemeye geç
                current_mahkeme_index = mahkeme_index + 1
                start_page = 1
                continue
        
        # Tüm mahkemeler tamamlandı
        print("\n" + "=" * 70)
        print("🎉 TÜM MAHKEMELER TAMAMLANDI!")
        print("=" * 70)
        print(f"📊 Toplam işlenen: {total_processed}")
        print(f"💾 Toplam kaydedilen: {total_saved[0] if isinstance(total_saved, list) else total_saved}")
        print("=" * 70)
        
        # Queue'daki kalan kararları kaydet
        if len(scraper.pending_saves) > 0:
            print(f"\n💾 Queue'daki kalan {len(scraper.pending_saves)} karar kaydediliyor...")
            batch_items = scraper.pending_saves[:]
            scraper.pending_saves.clear()
            saved_count = scraper.save_pending_batch(batch_items)
            print(f"  ✓ {saved_count} karar kaydedildi")
        
        # cleanup() zaten dirty databases'leri yükleyecek, ama açıkça belirtelim
        print("\n🧹 Temizlik yapılıyor...")
        scraper.cleanup()
        print("\n✅ Temizlik yapıldı, script sonlandırıldı.")
    
    except Exception as e:
        print(f"\n✗ Kritik hata: {e}")
        import traceback
        traceback.print_exc()
        # Dirty databases'leri yükle ve checkpoint kaydet (kritik hata durumunda)
        try:
            if 'scraper' in locals():
                # pCloud yükleme - ŞİMDİLİK DEVRE DIŞI
                # if scraper.pcloud_enabled:
                #     print(f"  💾 Kritik hata durumunda dirty databases pCloud'a yükleniyor...")
                #     scraper.upload_dirty_databases()
                
                # Mevcut mahkeme için checkpoint'i güncelle
                mahkemeler_checkpoint_local = {}
                if 'mahkemeler_checkpoint' in locals():
                    mahkemeler_checkpoint_local = mahkemeler_checkpoint
                elif 'mahkemeler_checkpoint' in globals():
                    mahkemeler_checkpoint_local = globals().get('mahkemeler_checkpoint', {})
                
                if 'checkpoint_prefix' in locals() and 'page' in locals():
                    if checkpoint_prefix not in mahkemeler_checkpoint_local:
                        mahkemeler_checkpoint_local[checkpoint_prefix] = {}
                    mahkemeler_checkpoint_local[checkpoint_prefix]['last_page'] = max(1, page - 21)  # 20 sayfa geriye al (güvenlik için)
                    if 'sonkarar' in locals() and 'sonkarar_id' in locals() and sonkarar_id:
                        mahkemeler_checkpoint_local[checkpoint_prefix]['sonkarar'] = sonkarar_id
                
                if 'checkpoint_file' in locals():
                    checkpoint_data = {
                        'current_mahkeme_index': mahkeme_index if 'mahkeme_index' in locals() else current_mahkeme_index if 'current_mahkeme_index' in locals() else 0,
                        'current_mahkeme_name': mahkeme_name if 'mahkeme_name' in locals() else current_mahkeme_name if 'current_mahkeme_name' in locals() else '',
                        'current_checkpoint_prefix': checkpoint_prefix if 'checkpoint_prefix' in locals() else '',
                        'last_page': max(1, (page - 21) if 'page' in locals() else (max(1, start_page - 21) if 'start_page' in locals() else 1)),  # 20 sayfa geriye al (güvenlik için)
                        'total_saved': total_saved[0] if 'total_saved' in locals() and isinstance(total_saved, list) and len(total_saved) > 0 else total_saved if 'total_saved' in locals() else 0,
                        'total_processed': total_processed if 'total_processed' in locals() else 0,
                        'skipped_decisions': scraper.skipped_decisions,
                        'skipped_pages': scraper.skipped_pages,
                        'failed_save_decisions': scraper.failed_save_decisions,
                        'corrupted_db_files': scraper.corrupted_db_files,
                        'mahkemeler': mahkemeler_checkpoint_local
                    }
                    checkpoint_name = "adaletcheckpoint.json"
                    checkpoint_dir = os.path.dirname(checkpoint_file)
                    if checkpoint_dir:
                        os.makedirs(checkpoint_dir, exist_ok=True)
                    with open(checkpoint_file, 'w', encoding='utf-8') as f:
                        json.dump(checkpoint_data, f, ensure_ascii=False, indent=2)
                    
                    # Checkpoint lokal dosyaya kaydedildi
                    
                    print(f"  📌 Checkpoint kaydedildi")
        except Exception as e2:
            print(f"  ⚠ Checkpoint kayıt hatası: {e2}")
        # Cleanup'ı garanti et (hata durumunda) - cleanup() dirty databases'leri otomatik yükleyecek
        try:
            if 'scraper' in locals() or 'scraper' in globals():
                scraper_obj = locals().get('scraper') or globals().get('scraper')
                if scraper_obj:
                    scraper_obj.cleanup()
        except:
            pass
    finally:
        # Her durumda cleanup yap (normal sonlandırma, exception, kill, vb.)
        try:
            if 'scraper' in locals() or 'scraper' in globals():
                scraper_obj = locals().get('scraper') or globals().get('scraper')
                if scraper_obj:
                    # Dirty databases'leri yükle - ŞİMDİLİK DEVRE DIŞI
                    # if scraper_obj.pcloud_enabled and scraper_obj.dirty_databases:
                    #     print(f"\n💾 Final cleanup: Bekleyen {len(scraper_obj.dirty_databases)} veritabanı yükleniyor...")
                    #     scraper_obj.upload_dirty_databases()
                    scraper_obj.cleanup()
        except:
            pass


if __name__ == "__main__":
    main()

