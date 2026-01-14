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
        self.pcloud_checkpoint_path = 'EVG_data/istinaf/checkpoints'  # Checkpoint dosyaları için pCloud path (istinaf.py ile aynı)
        
        # pCloud ayarları (.env.local dosyasından oku)
        self.pcloud_enabled = get_env_var('PCLOUD_ENABLED', 'true').lower() == 'true'
        self.pcloud_email = get_env_var('PCLOUD_EMAIL', '')
        self.pcloud_password = get_env_var('PCLOUD_PASSWORD', '')
        self.pcloud_data_center = get_env_var('PCLOUD_DATA_CENTER', 'eu')  # 'eu' veya 'us'
        self.pcloud_base_path = 'EVG_data/istinaf/Bölge Adliye Mahkemesi'  # pCloud'ta kaydedilecek yol (istinaf.py ile aynı)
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
        self.db_retry_count = {}  # Her veritabanı için deneme sayacı (pcloud_path -> count)
        self.max_db_retries = 3  # Her veritabanı için maksimum deneme sayısı
        
        # Performans optimizasyonu: Batch yükleme
        self.dirty_databases = set()  # Yüklenmeyi bekleyen veritabanları (pcloud_path)
        self.upload_batch_size = 10  # Her 10 kayıt sonrası yükle
        self.upload_interval = 30  # 30 saniyede bir yükle
        self.db_cache_ttl = 300  # Veritabanı cache TTL (5 dakika)
        self.last_upload_time = 0  # Son yükleme zamanı
        self.upload_thread_running = False  # Yükleme thread durumu
        self.db_file_cache = {}  # Dosya cache: {pcloud_path: (temp_path, last_modified_time)}
        
        # URL cache: {pcloud_path: {url: bool}} - Her veritabanı için ayrı cache
        # Her dosya için URL'lerin o dosyada olup olmadığını cache'ler
        self.url_cache = {}  # URL cache: {pcloud_path: {url: True/False}}
        self.url_cache_lock = threading.Lock()  # URL cache için thread-safe lock
        self.download_workers = 5  # Paralel indirme işçi sayısı
        self.save_workers = 5  # Paralel kayıt işçi sayısı
        
        # Checkpoint bilgileri (pCloud'a yükleme sonrası checkpoint oluşturmak için)
        self.current_query = None
        self.current_page = 1
        self.current_total_saved = 0
        self.current_total_processed = 0
        self.checkpoint_lock = threading.Lock()  # Checkpoint oluşturma için thread-safe lock
        
        # Yedekleme için sayaçlar (her veritabanı için ayrı)
        self.save_count = {}  # {pcloud_path: count} - Her veritabanı için kayıt sayacı
        self.backup_interval = 200  # Her 200 kararda bir yedekleme
        self.backup_lock = threading.Lock()  # Yedekleme için thread-safe lock
        
        print("   [DEBUG] Session headers ayarlanıyor...")
        sys.stdout.flush()
        # Session headers - emsal.uyap.gov.tr için
        # Brotli (br) encoding manual decode ediliyor
        self.session.headers.update({
            'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/142.0.0.0 Safari/537.36',
            'Accept': '*/*',
            'Accept-Language': 'tr-TR,tr;q=0.9,en-US;q=0.8,en;q=0.7',
            'Accept-Encoding': 'gzip, deflate, br, zstd',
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
        if final_dirty_count < initial_dirty_count:
            # pCloud'a yükleme olmuş, checkpoint oluştur
            self.create_checkpoint_after_upload()
        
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
            
            # Headers'ı ayarla - İstinaf formatı
            self.session.headers.update({
                'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/142.0.0.0 Safari/537.36',
                'Accept': '*/*',
                'Accept-Language': 'tr-TR,tr;q=0.9,en-US;q=0.8,en;q=0.7',
                'Accept-Encoding': 'gzip, deflate, br, zstd',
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
    
    def search(self, query: str = "", retry_count: int = 0, mahkeme_info: Dict = None) -> Optional[Dict]:
        """Arama yap ve sonuç sayısını al - emsal.uyap.gov.tr İstinaf formatı"""
        import sys
        import json
        
        if mahkeme_info:
            mahkeme_name = mahkeme_info.get("name", "Mahkeme")
            print(f"🔍 Arama yapılıyor: {mahkeme_name}...")
        else:
            print(f"🔍 Arama yapılıyor: '{query}'...")
        sys.stdout.flush()
        
        # Önce detayliArama endpoint'ini çağır (HTML response döner, aramayı başlatır)
        url = f"{self.base_url}/detayliArama"
        
        # Payload oluştur (pageNumber ve pageSize YOK) - İstinaf formatı
        if mahkeme_info:
            payload = {
                "data": {
                    "arananKelime": "karar",
                    "Bam Hukuk Mahkemeleri": mahkeme_info.get("birimHukukMah", ""),
                    "birimHukukMah": mahkeme_info.get("birimHukukMah", ""),
                    "esasYil": "",
                    "esasIlkSiraNo": "",
                    "esasSonSiraNo": "",
                    "kararYil": "",
                    "kararIlkSiraNo": "",
                    "kararSonSiraNo": "",
                    "baslangicTarihi": "",
                    "bitisTarihi": "",
                    "siralama": "1",
                    "siralamaDirection": "asc"
                }
            }
        else:
            payload = {
                "data": {
                    "arananKelime": "karar",
                    "Bam Hukuk Mahkemeleri": "",
                    "birimHukukMah": "",
                    "esasYil": "",
                    "esasIlkSiraNo": "",
                    "esasSonSiraNo": "",
                    "kararYil": "",
                    "kararIlkSiraNo": "",
                    "kararSonSiraNo": "",
                    "baslangicTarihi": "",
                    "bitisTarihi": "",
                    "siralama": "1",
                    "siralamaDirection": "asc"
                }
            }
        
        # Timeout süresini retry sayısına göre artır
        timeout = 30 + (retry_count * 30)
        if timeout > 120:
            timeout = 120
        
        try:
            # detayliArama endpoint'ine POST isteği gönder (HTML response bekleniyor)
            response = self.session.post(url, json=payload, timeout=timeout)
            
            # Response içeriğini kontrol et
            content_encoding = response.headers.get('Content-Encoding', '').lower()
            
            if content_encoding == 'br' and BROTLI_AVAILABLE:
                try:
                    response_text = brotli.decompress(response.content).decode('utf-8')
                except Exception:
                    response_text = response.text
            else:
                response_text = response.text
            
            if response.status_code != 200:
                print(f"  ✗ detayliArama hatası: Status code {response.status_code}")
                if retry_count < 3:
                    wait_time = (retry_count + 1) * 5
                    print(f"  ⏸️  {wait_time} saniye bekleniyor, tekrar deneniyor...")
                    time.sleep(wait_time)
                    self.reset_session()
                    return self.search(query, retry_count=retry_count + 1, mahkeme_info=mahkeme_info)
                else:
                    return None
            
            # HTML response alındı, şimdi aramadetaylist ile sonuçları al
            # İlk sayfayı çekerek toplam sonuç sayısını al
            json_response = self.get_search_results(query, page=1, page_size=1, mahkeme_info=mahkeme_info)
            
        except Exception as e:
            print(f"  ✗ detayliArama exception: {e}")
            if retry_count < 3:
                wait_time = (retry_count + 1) * 5
                print(f"  ⏸️  {wait_time} saniye bekleniyor, tekrar deneniyor...")
                time.sleep(wait_time)
                self.reset_session()
                return self.search(query, retry_count=retry_count + 1, mahkeme_info=mahkeme_info)
            else:
                return None
        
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
    
    def get_latest_decision_id(self, mahkeme_info: Dict, max_retries: int = 3) -> Optional[str]:
        """Mahkeme için en yeni kararın ID'sini al (siralamaDirection: "desc" ile)"""
        import sys
        
        for attempt in range(max_retries):
            try:
                # En yeni kararı almak için desc sıralama ile ilk sayfayı çek
                url = f"{self.base_url}/aramadetaylist"
                
                payload = {
                    "data": {
                        "arananKelime": "karar",
                        "Bam Hukuk Mahkemeleri": mahkeme_info.get("birimHukukMah", ""),
                        "birimHukukMah": mahkeme_info.get("birimHukukMah", ""),
                        "esasYil": "",
                        "esasIlkSiraNo": "",
                        "esasSonSiraNo": "",
                        "kararYil": "",
                        "kararIlkSiraNo": "",
                        "kararSonSiraNo": "",
                        "baslangicTarihi": "",
                        "bitisTarihi": "",
                        "pageNumber": 1,
                        "pageSize": 1,
                        "siralama": "1",
                        "siralamaDirection": "desc"  # En yeni karar için desc
                    }
                }
                
                response = self.session.post(url, json=payload, timeout=30)
                
                # Brotli decode kontrolü
                content_encoding = response.headers.get('Content-Encoding', '').lower()
                if content_encoding == 'br' and BROTLI_AVAILABLE:
                    try:
                        response_text = brotli.decompress(response.content).decode('utf-8')
                    except Exception:
                        response_text = response.text
                else:
                    response_text = response.text
                
                if response.status_code == 200:
                    # Önce XML kontrolü yap
                    if response_text.strip().startswith('<'):
                        # XML response - parse et
                        soup = BeautifulSoup(response_text, 'xml')
                        
                        # AdaletResponseDto > data > data yapısını parse et
                        adalet_response = soup.find('AdaletResponseDto')
                        if not adalet_response:
                            print(f"  ⚠ XML formatında AdaletResponseDto bulunamadı (deneme {attempt + 1}/{max_retries})")
                            if attempt < max_retries - 1:
                                time.sleep(2)
                                continue
                            return None
                        
                        data_wrapper = adalet_response.find('data')
                        if not data_wrapper:
                            print(f"  ⚠ XML formatında data bulunamadı (deneme {attempt + 1}/{max_retries})")
                            if attempt < max_retries - 1:
                                time.sleep(2)
                                continue
                            return None
                        
                        # İlk data elementini bul (en yeni karar)
                        first_data = data_wrapper.find('data', recursive=False)
                        if first_data:
                            id_elem = first_data.find('id')
                            if id_elem:
                                latest_id = id_elem.get_text(strip=True)
                                if latest_id:
                                    return latest_id
                        
                        print(f"  ⚠ XML'de id bulunamadı (deneme {attempt + 1}/{max_retries})")
                        if attempt < max_retries - 1:
                            time.sleep(2)
                            continue
                        return None
                    else:
                        # JSON response
                        json_data = json.loads(response_text)
                        data = json_data.get('data', {})
                        if data and 'data' in data and len(data['data']) > 0:
                            latest_decision = data['data'][0]
                            latest_id = latest_decision.get('id', '')
                            # Null kontrolü
                            if latest_id and latest_id.strip():
                                return latest_id
                            else:
                                print(f"  ⚠ Mahkeme null döndü (deneme {attempt + 1}/{max_retries})")
                                if attempt < max_retries - 1:
                                    time.sleep(2)
                                    continue
                                return None
                        else:
                            print(f"  ⚠ Mahkeme sonuç döndürmedi (deneme {attempt + 1}/{max_retries})")
                            if attempt < max_retries - 1:
                                time.sleep(2)
                                continue
                            return None
                else:
                    print(f"  ⚠ HTTP {response.status_code} (deneme {attempt + 1}/{max_retries})")
                    if attempt < max_retries - 1:
                        time.sleep(2)
                        continue
                    return None
                
            except Exception as e:
                print(f"  ⚠ En yeni karar ID'si alınamadı (deneme {attempt + 1}/{max_retries}): {e}")
                if attempt < max_retries - 1:
                    time.sleep(2)
                    continue
                return None
        
                return None
    
    def get_search_results(self, query: str = "", page: int = 1, page_size: int = 100, retry_count: int = 0, mahkeme_info: Dict = None) -> Optional[Dict]:
        """Arama sonuçlarını al - emsal.uyap.gov.tr İstinaf formatı (JSON)"""
        import json
        
        # İlk sayfa için önce detayliArama çağrısı yap (arama başlatılır) - İstinaf formatı
        if page == 1 and mahkeme_info:
            detayli_url = f"{self.base_url}/detayliArama"
            detayli_payload = {
                "data": {
                    "arananKelime": "karar",
                    "Bam Hukuk Mahkemeleri": mahkeme_info.get("birimHukukMah", ""),
                    "birimHukukMah": mahkeme_info.get("birimHukukMah", ""),
                    "esasYil": "",
                    "esasIlkSiraNo": "",
                    "esasSonSiraNo": "",
                    "kararYil": "",
                    "kararIlkSiraNo": "",
                    "kararSonSiraNo": "",
                    "baslangicTarihi": "",
                    "bitisTarihi": "",
                    "siralama": "1",
                    "siralamaDirection": "asc"
                }
            }
            try:
                detayli_response = self.session.post(detayli_url, json=detayli_payload, timeout=30)
                if detayli_response.status_code == 200:
                    # HTML response alındı, arama başlatıldı
                    pass
                else:
                    print(f"  ⚠ detayliArama hatası: Status code {detayli_response.status_code}")
            except Exception as e:
                print(f"  ⚠ detayliArama exception: {e}")
        
        # Sonuç listesi için endpoint
        url = f"{self.base_url}/aramadetaylist"
        
        # Mahkeme bilgisi varsa özel payload, yoksa genel arama - İstinaf formatı
        if mahkeme_info:
            payload = {
                "data": {
                    "arananKelime": "karar",
                    "Bam Hukuk Mahkemeleri": mahkeme_info.get("birimHukukMah", ""),
                    "birimHukukMah": mahkeme_info.get("birimHukukMah", ""),
                    "esasYil": "",
                    "esasIlkSiraNo": "",
                    "esasSonSiraNo": "",
                    "kararYil": "",
                    "kararIlkSiraNo": "",
                    "kararSonSiraNo": "",
                    "baslangicTarihi": "",
                    "bitisTarihi": "",
                    "pageNumber": page,
                    "pageSize": page_size,
                    "siralama": "1",
                    "siralamaDirection": "asc"
                }
            }
            # Debug: Payload'ı göster (ilk sayfa için)
            if page == 1:
                print(f"  🔍 Debug: Payload gönderiliyor (sayfa {page}):")
                print(f"  {json.dumps(payload, ensure_ascii=False, indent=2)}")
                print(f"  🔍 Debug: URL: {url}")
        else:
            # Genel arama - İstinaf formatı
            payload = {
                "data": {
                    "arananKelime": "karar",
                    "Bam Hukuk Mahkemeleri": "",
                    "birimHukukMah": "",
                    "esasYil": "",
                    "esasIlkSiraNo": "",
                    "esasSonSiraNo": "",
                    "kararYil": "",
                    "kararIlkSiraNo": "",
                    "kararSonSiraNo": "",
                    "baslangicTarihi": "",
                    "bitisTarihi": "",
                    "pageNumber": page,
                    "pageSize": page_size,
                    "siralama": "1",
                    "siralamaDirection": "asc"
                }
            }
        
        # Timeout süresini retry sayısına göre artır (30s, 60s, 120s)
        timeout = 30 + (retry_count * 30)
        if timeout > 120:
            timeout = 120  # Max 120 saniye
        
        try:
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
            
            if response.status_code == 200:
                # Response boş mu kontrol et
                if not response_text or response_text.strip() == '':
                    print(f"✗ Response boş!")
                    print(f"  🔍 Debug: Status code: {response.status_code}")
                    print(f"  🔍 Debug: Headers: {dict(response.headers)}")
                    if mahkeme_info:
                        print(f"  🔍 Debug: mahkeme_info: {mahkeme_info.get('name', 'N/A')}")
                    return None
                
                try:
                    # Önce XML kontrolü yap
                    if response_text.strip().startswith('<'):
                        # XML response - parse et
                        soup = BeautifulSoup(response_text, 'xml')
                        
                        # AdaletResponseDto > data > data yapısını parse et
                        adalet_response = soup.find('AdaletResponseDto')
                        if not adalet_response:
                            print(f"  ⚠ XML formatında AdaletResponseDto bulunamadı")
                            return None
                        
                        # Önce metadata'yı kontrol et - hata var mı?
                        metadata_elem = adalet_response.find('metadata')
                        if metadata_elem:
                            fmt_type_elem = metadata_elem.find('FMTY')
                            fmc_elem = metadata_elem.find('FMC')
                            fmte_elem = metadata_elem.find('FMTE')
                            
                            fmt_type = fmt_type_elem.get_text(strip=True) if fmt_type_elem else ''
                            fmc = fmc_elem.get_text(strip=True) if fmc_elem else ''
                            fmte = fmte_elem.get_text(strip=True) if fmte_elem else ''
                            
                            # Hata kontrolü - eğer ERROR varsa None döndür
                            if fmt_type == 'ERROR':
                                if 'DisplayCaptcha' in str(fmte):
                                    # Captcha hatası - recursive retry yapılacak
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
                                else:
                                    # Diğer hata türleri (Runtime exception, vb.)
                                    print(f"  ✗ Sunucu hatası (sayfa {page}): {fmc}")
                                    print(f"   Hata mesajı: {fmte}")
                                    if mahkeme_info:
                                        print(f"   Mahkeme: {mahkeme_info.get('name', 'N/A')}")
                                    
                                    # Hata durumunda None döndür - boş sonuç döndürme
                                    # Retry mekanizması - bazı hatalar geçici olabilir
                                    if retry_count < 2:  # Max 2 retry (captcha'dan daha az)
                                        wait_time = (retry_count + 1) * 5  # 5s, 10s
                                        print(f"  ⏸️  {wait_time} saniye bekleniyor, tekrar deneniyor...")
                                        time.sleep(wait_time)
                                        # Session'ı yeniden başlat
                                        self.reset_session()
                                        return self.get_search_results(query, page, page_size, retry_count=retry_count + 1, mahkeme_info=mahkeme_info)
                                    else:
                                        print(f"  ✗ Max retry sayısına ulaşıldı, None döndürülüyor")
                                        return None
                        
                        data_wrapper = adalet_response.find('data')
                        if not data_wrapper:
                            print(f"  ⚠ XML formatında data bulunamadı")
                            return None
                        
                        # Tüm data elementlerini bul
                        data_items = data_wrapper.find_all('data', recursive=False)
                        
                        # Eğer data_items boşsa veya sadece boş data varsa None döndür
                        if not data_items or (len(data_items) == 1 and not data_items[0].get_text(strip=True) and not data_items[0].find_all()):
                            # Boş data elementi var ama içerik yok
                            print(f"  ⚠ XML'de boş data elementi bulundu (sayfa {page})")
                            return None
                        
                        # JSON formatına çevir
                        json_data = {
                            'data': {
                                'data': []
                            },
                            'metadata': {
                                'FMTY': 'SUCCESS'
                            }
                        }
                        
                        for item in data_items:
                            item_dict = {}
                            for child in item.children:
                                if hasattr(child, 'name') and child.name:
                                    tag_name = child.name
                                    tag_text = child.get_text(strip=True) if child.string else ''
                                    item_dict[tag_name] = tag_text
                            
                            if item_dict:
                                json_data['data']['data'].append(item_dict)
                        
                        # Eğer hiç geçerli item yoksa None döndür
                        if not json_data['data']['data']:
                            print(f"  ⚠ XML'de geçerli data bulunamadı (sayfa {page})")
                            return None
                        
                        # recordsTotal ve recordsFiltered bilgilerini ekle (eğer varsa)
                        records_total_elem = data_wrapper.find('recordsTotal')
                        records_filtered_elem = data_wrapper.find('recordsFiltered')
                        if records_total_elem:
                            json_data['data']['recordsTotal'] = int(records_total_elem.get_text(strip=True)) if records_total_elem.get_text(strip=True).isdigit() else len(json_data['data']['data'])
                        else:
                            json_data['data']['recordsTotal'] = len(json_data['data']['data'])
                        
                        if records_filtered_elem:
                            json_data['data']['recordsFiltered'] = int(records_filtered_elem.get_text(strip=True)) if records_filtered_elem.get_text(strip=True).isdigit() else len(json_data['data']['data'])
                        else:
                            json_data['data']['recordsFiltered'] = len(json_data['data']['data'])
                    else:
                        # JSON response döndür
                        json_data = json.loads(response_text)
                    
                    # Captcha ve diğer hata kontrolleri (hem XML hem JSON için)
                    metadata = json_data.get('metadata', {})
                    fmt_type = metadata.get('FMTY', '')
                    fmte = metadata.get('FMTE', '')
                    fmc = metadata.get('FMC', '')
                    
                    if fmt_type == 'ERROR':
                        if 'DisplayCaptcha' in str(fmte):
                            # Captcha hatası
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
                        else:
                            # Diğer hata türleri (Runtime exception, vb.)
                            print(f"  ✗ Sunucu hatası (sayfa {page}): {fmc}")
                            print(f"   Hata mesajı: {fmte}")
                            if mahkeme_info:
                                print(f"   Mahkeme: {mahkeme_info.get('name', 'N/A')}")
                            
                            # Hata durumunda None döndür - boş sonuç döndürme
                            # Retry mekanizması - bazı hatalar geçici olabilir
                            if retry_count < 2:  # Max 2 retry (captcha'dan daha az)
                                wait_time = (retry_count + 1) * 5  # 5s, 10s
                                print(f"  ⏸️  {wait_time} saniye bekleniyor, tekrar deneniyor...")
                                time.sleep(wait_time)
                                # Session'ı yeniden başlat
                                self.reset_session()
                                return self.get_search_results(query, page, page_size, retry_count=retry_count + 1, mahkeme_info=mahkeme_info)
                            else:
                                print(f"  ✗ Max retry sayısına ulaşıldı, None döndürülüyor")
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
                    # HTML response olabilir, kontrol et
                    if response_text.strip().startswith('<'):
                        print(f"   ⚠ Response HTML formatında görünüyor (hata sayfası olabilir)")
                    if mahkeme_info:
                        print(f"  🔍 Debug: mahkeme_info: {mahkeme_info.get('name', 'N/A')}")
                    return None
            elif response.status_code == 404:
                print(f"  ⚠ Sayfa bulunamadı (404) - muhtemelen son sayfa")
                return None
            elif response.status_code == 429:
                print(f"  ⚠ Rate limit (429) - bekleniyor...")
                time.sleep(2)
                return None
            else:
                print(f"✗ Sonuç alma hatası: {response.status_code}")
                print(f"   Response Headers: {dict(response.headers)}")
                print(f"   Response Text (ilk 1000 karakter): {response_text[:1000]}")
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
        """Arama sonuçlarını parse et - emsal.uyap.gov.tr İstinaf JSON formatı"""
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
                    
                    # Boş ID kontrolü - eğer ID yoksa veya boşsa bu item'ı atla
                    if not karar_id or not str(karar_id).strip():
                        continue
                    
                    daire = item.get('daire', '')
                    esas_no = item.get('esasNo', '')
                    karar_no = item.get('kararNo', '')
                    karar_tarihi = item.get('kararTarihi', '')
                    durum = item.get('durum', '')
                    
                    # Başlık oluştur
                    title = f"{daire} - E. {esas_no} K. {karar_no} T. {karar_tarihi}"
                    
                    # URL oluştur (id ile - karar detay endpoint'i getDokuman)
                    url = f"{self.base_url}/getDokuman?id={karar_id}"
                    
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
        """Karar detayını al - emsal.uyap.gov.tr İstinaf formatı"""
        start_time = time.time()
        
        try:
            # URL'den karar ID'sini çıkar
            # Format: https://emsal.uyap.gov.tr/getDokuman?id={id}
            karar_id = url
            if 'id=' in url:
                karar_id = url.split('id=')[-1].split('&')[0]
            elif '/' in url:
                karar_id = url.rstrip('/').split('/')[-1]
            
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
                except Exception:
                    # Brotli decode başarısız, response.text'e geç (normal fallback)
                    response_text = response.text
            else:
                response_text = response.text
            
            if response.status_code == 200:
                try:
                    # Önce XML kontrolü yap
                    if response_text.strip().startswith('<'):
                        # XML response - parse et
                        soup = BeautifulSoup(response_text, 'xml')
                        
                        # AdaletResponseDto > metadata yapısını kontrol et
                        adalet_response = soup.find('AdaletResponseDto')
                        if not adalet_response:
                            print(f"  ⚠ XML formatında AdaletResponseDto bulunamadı (ID: {karar_id})")
                            return None
                        
                        metadata_elem = adalet_response.find('metadata')
                        if metadata_elem:
                            fmt_type_elem = metadata_elem.find('FMTY')
                            fmc_elem = metadata_elem.find('FMC')
                            fmte_elem = metadata_elem.find('FMTE')
                            
                            fmt_type = fmt_type_elem.get_text(strip=True) if fmt_type_elem else ''
                            fmc = fmc_elem.get_text(strip=True) if fmc_elem else ''
                            fmte = fmte_elem.get_text(strip=True) if fmte_elem else ''
                            
                            # Captcha hatası kontrolü
                            if fmt_type == 'ERROR' and 'DisplayCaptcha' in str(fmte):
                                self.captcha_count += 1
                                self.last_captcha_time = time.time()
                                
                                max_captcha_retries = 10  # Captcha için maksimum deneme sayısı (en az 10 kere denenecek)
                                if retry_count >= max_captcha_retries:
                                    print(f"  ⚠ Captcha hatası (ID: {karar_id}) - {max_captcha_retries} kez denendi, karar atlanıyor...")
                                    return {'skipped': True, 'karar_id': karar_id, 'url': url}
                                
                                print(f"  ⚠ Captcha hatası (ID: {karar_id}) - Toplam: {self.captcha_count} [Deneme {retry_count + 1}/{max_captcha_retries}]")
                                print(f"  ⏸️  10 saniye bekleniyor (bekleyen kararlar kaydediliyor), sonra tekrar denenecek...")
                                self.wait_with_save(10)
                                
                                # Session'ı yeniden başlat (yeni cookie al)
                                self.reset_session()
                                
                                print(f"  🔄 Tekrar deneniyor (ID: {karar_id})...")
                                return self.get_decision_detail(url, retry_count=retry_count + 1)
                            
                            # Genel hata kontrolü
                            if fmt_type == 'ERROR':
                                print(f"  ⚠ Sunucu hatası (ID: {karar_id}): {fmc}")
                                if fmte:
                                    print(f"   Mesaj: {fmte[:100]}")
                                return None
                            
                            # Başarılı XML response - data elementini bul
                            data_elem = adalet_response.find('data')
                            if data_elem:
                                html_content = data_elem.get_text(strip=True)
                                if not html_content:
                                    print(f"  ✗ Karar içeriği boş (ID: {karar_id})")
                                    return None
                            else:
                                print(f"  ✗ XML'de data elementi bulunamadı (ID: {karar_id})")
                                return None
                        else:
                            print(f"  ⚠ XML formatında metadata bulunamadı (ID: {karar_id})")
                            return None
                    else:
                        # JSON response parse et
                        try:
                            json_data = json.loads(response_text)
                        except json.JSONDecodeError:
                            # JSON parse başarısız, XML olabilir mi kontrol et
                            if response_text.strip().startswith('<'):
                                # XML response - parse et
                                soup = BeautifulSoup(response_text, 'xml')
                                
                                # AdaletResponseDto > metadata yapısını kontrol et
                                adalet_response = soup.find('AdaletResponseDto')
                                if not adalet_response:
                                    print(f"  ⚠ JSON parse hatası ve XML formatında AdaletResponseDto bulunamadı (ID: {karar_id})")
                                    print(f"   Response text (ilk 500 karakter): {response_text[:500]}")
                                    return None
                                
                                metadata_elem = adalet_response.find('metadata')
                                if metadata_elem:
                                    fmt_type_elem = metadata_elem.find('FMTY')
                                    fmc_elem = metadata_elem.find('FMC')
                                    fmte_elem = metadata_elem.find('FMTE')
                                    
                                    fmt_type = fmt_type_elem.get_text(strip=True) if fmt_type_elem else ''
                                    fmc = fmc_elem.get_text(strip=True) if fmc_elem else ''
                                    fmte = fmte_elem.get_text(strip=True) if fmte_elem else ''
                                    
                                    # Hata kontrolü
                                    if fmt_type == 'ERROR':
                                        print(f"  ⚠ Sunucu hatası (ID: {karar_id}): {fmc}")
                                        if fmte:
                                            print(f"   Mesaj: {fmte[:100]}")
                                        return None
                                
                                # XML'de data elementi yoksa veya boşsa
                                data_elem = adalet_response.find('data')
                                if not data_elem or not data_elem.get_text(strip=True):
                                    print(f"  ✗ XML response'da karar içeriği bulunamadı (ID: {karar_id})")
                                    return None
                                
                                html_content = data_elem.get_text(strip=True)
                            else:
                                print(f"  ✗ JSON parse hatası ve XML formatı değil (ID: {karar_id})")
                                print(f"   Response text (ilk 500 karakter): {response_text[:500]}")
                                return None
                        
                        # JSON parse başarılı, devam et
                        if 'json_data' in locals():
                            # Metadata'dan hata kontrolü yap
                            metadata = json_data.get('metadata', {})
                            fmt_type = metadata.get('FMTY', '')
                            fmc = metadata.get('FMC', '')
                            fmte = metadata.get('FMTE', '')
                            
                            # Captcha hatası kontrolü
                            if fmt_type == 'ERROR' and 'DisplayCaptcha' in str(fmte):
                                self.captcha_count += 1
                                self.last_captcha_time = time.time()
                                
                                max_captcha_retries = 3  # Captcha için maksimum deneme sayısı
                                if retry_count >= max_captcha_retries:
                                    print(f"  ⚠ Captcha hatası (ID: {karar_id}) - {max_captcha_retries} kez denendi, karar atlanıyor...")
                                    return {'skipped': True, 'karar_id': karar_id, 'url': url}
                                
                                print(f"  ⚠ Captcha hatası (ID: {karar_id}) - Toplam: {self.captcha_count} [Deneme {retry_count + 1}/{max_captcha_retries}]")
                                print(f"  ⏸️  10 saniye bekleniyor (bekleyen kararlar kaydediliyor), sonra tekrar denenecek...")
                                self.wait_with_save(10)
                                
                                # Session'ı yeniden başlat (yeni cookie al)
                                self.reset_session()
                                
                                print(f"  🔄 Tekrar deneniyor (ID: {karar_id})...")
                                return self.get_decision_detail(url, retry_count=retry_count + 1)
                            
                            # Genel hata kontrolü
                            if fmt_type == 'ERROR':
                                print(f"  ⚠ Sunucu hatası (ID: {karar_id}): {fmc}")
                                if fmte:
                                    print(f"   Mesaj: {fmte[:100]}")
                                return None
                            
                            # Response formatı (İstinaf): {"data": "<html>...</html>", "metadata": {"FMTY": "SUCCESS", ...}}
                            # data alanı HTML string içerir, metadata alanı işlem sonucu bilgilerini içerir
                            html_content = json_data.get('data', '')
                            
                            # html_content kontrolü (hem JSON hem XML için)
                            # XML durumunda html_content zaten tanımlanmış olmalı (satır 1434'te)
                            # JSON durumunda html_content yukarıda tanımlanmış olmalı
                            if 'html_content' not in locals():
                                print(f"  ✗ Karar içeriği bulunamadı (ID: {karar_id})")
                                return None
                            
                            if not html_content:
                                print(f"  ✗ Karar içeriği boş (ID: {karar_id})")
                                # Debug için response'un tamamını kontrol et
                                if 'json_data' in locals():
                                    print(f"   JSON Response Keys: {list(json_data.keys()) if isinstance(json_data, dict) else 'Not a dict'}")
                                print(f"   Response text (ilk 500 karakter): {response_text[:500]}")
                                return None
                            
                            # HTML içeriğini parse et
                            soup = BeautifulSoup(html_content, 'html.parser')
                            
                            # Başlık çıkar (HTML'den) - İstinaf formatı
                            title = ""
                            title_tag = soup.find('title')
                            if title_tag:
                                title = title_tag.get_text(strip=True)
                            
                            # Eğer title yoksa, body içindeki ilk başlığı al - İstinaf formatı
                            if not title:
                                body = soup.find('body')
                                if body:
                                    # İstinaf karar formatı: T.C. [ŞEHİR] BÖLGE ADLİYE MAHKEMESİ [DAİRE] DOSYA NO: [NO] KARAR NO: [NO]
                                    # Font tag'lerinden başlık çıkar
                                    fonts = body.find_all('font')
                                    for font in fonts:
                                        text = font.get_text(strip=True)
                                        # İstinaf karar başlığı için "BÖLGE ADLİYE MAHKEMESİ" veya "KARAR" veya "DOSYA NO" kontrolü
                                        if 'BÖLGE ADLİYE MAHKEMESİ' in text or 'KARAR' in text or 'DOSYA NO' in text or 'ESAS NO' in text:
                                            # İlk satırları başlık olarak al (mahkeme adı, dosya no, karar no)
                                            lines = text.split('\n')
                                            title_parts = []
                                            for line in lines[:10]:  # İlk 10 satırı kontrol et
                                                line_stripped = line.strip()
                                                if line_stripped and (
                                                    'BÖLGE ADLİYE MAHKEMESİ' in line_stripped or
                                                    'DOSYA NO' in line_stripped or
                                                    'KARAR NO' in line_stripped or
                                                    'ESAS NO' in line_stripped or
                                                    line_stripped.startswith('T.C.')
                                                ):
                                                    title_parts.append(line_stripped)
                                                    if len(title_parts) >= 3:  # Mahkeme, Dosya No, Karar No yeterli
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
        """/index endpoint'inden HTML'i çekip BAM Hukuk Mahkemeleri listesini parse et"""
        import sys
        max_retries = 5  # Maksimum 5 deneme
        
        try:
            if retry_count == 0:
                print("  📋 Mahkeme listesi alınıyor...")
            else:
                print(f"  📋 Mahkeme listesi tekrar alınıyor (Deneme {retry_count + 1}/{max_retries})...")
            sys.stdout.flush()
            
            # /index endpoint'ine GET isteği gönder (HTML sayfası için farklı headers)
            url = f"{self.base_url}/index"
            # HTML sayfası için headers'ı geçici olarak güncelle
            original_headers = self.session.headers.copy()
            html_headers = {
                'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,image/apng,*/*;q=0.8,application/signed-exchange;v=b3;q=0.7',
                'Accept-Encoding': 'gzip, deflate, br, zstd',
                'Accept-Language': 'tr-TR,tr;q=0.9,en-US;q=0.8,en;q=0.7',
                'Connection': 'keep-alive',
                'Host': 'emsal.uyap.gov.tr',
                'Referer': 'https://emsal.uyap.gov.tr/index',
                'sec-ch-ua': '"Chromium";v="142", "Google Chrome";v="142", "Not_A Brand";v="99"',
                'sec-ch-ua-mobile': '?0',
                'sec-ch-ua-platform': '"Windows"',
                'sec-fetch-dest': 'document',
                'sec-fetch-mode': 'navigate',
                'sec-fetch-site': 'same-origin',
                'sec-fetch-user': '?1',
                'upgrade-insecure-requests': '1',
                'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/142.0.0.0 Safari/537.36'
            }
            self.session.headers.update(html_headers)
            
            response = self.session.get(url, timeout=30)
            
            # Brotli decode kontrolü
            content_encoding = response.headers.get('Content-Encoding', '').lower()
            if content_encoding == 'br' and BROTLI_AVAILABLE:
                try:
                    html_content = brotli.decompress(response.content).decode('utf-8')
                except Exception:
                    html_content = response.text
            else:
                html_content = response.text
            
            if response.status_code != 200:
                print(f"  ⚠ /index endpoint hatası: {response.status_code}")
                if retry_count < max_retries:
                    wait_time = (retry_count + 1) * 3  # 3s, 6s, 9s, 12s, 15s
                    print(f"  ⏸️  {wait_time} saniye bekleniyor, tekrar deneniyor ({retry_count + 1}/{max_retries})...")
                    time.sleep(wait_time)
                    self.reset_session()
                    return self.fetch_mahkeme_listesi(retry_count=retry_count + 1)
                return []
            
            # HTML'i parse et
            soup = BeautifulSoup(html_content, 'html.parser')
            
            # "Bam Hukuk Mahkemeleri" select'ini bul
            mahkeme_listesi = []
            select = soup.find('select', {'name': 'Bam Hukuk Mahkemeleri'})
            
            if select:
                # Tüm option'ları bul
                options = select.find_all('option')
                for option in options:
                    value = option.get('value', '').strip()
                    if value:  # Boş değerleri atla
                        mahkeme_listesi.append(value)
                
                if mahkeme_listesi:
                    print(f"  ✅ {len(mahkeme_listesi)} adet BAM Hukuk Mahkemesi bulundu")
                    sys.stdout.flush()
                    return mahkeme_listesi
                else:
                    print(f"  ⚠ Select bulundu ama option bulunamadı")
                    sys.stdout.flush()
            else:
                print(f"  ⚠ 'Bam Hukuk Mahkemeleri' select'i bulunamadı")
                sys.stdout.flush()
            
            # Select bulunamadı veya boş liste - tekrar dene
            if retry_count < max_retries:
                wait_time = (retry_count + 1) * 3  # 3s, 6s, 9s, 12s, 15s
                print(f"  ⏸️  {wait_time} saniye bekleniyor, tekrar deneniyor ({retry_count + 1}/{max_retries})...")
                time.sleep(wait_time)
                self.reset_session()
                return self.fetch_mahkeme_listesi(retry_count=retry_count + 1)
            
            return mahkeme_listesi
            
        except Exception as e:
            print(f"  ✗ Mahkeme listesi alınamadı: {e}")
            if retry_count < max_retries:
                wait_time = (retry_count + 1) * 3  # 3s, 6s, 9s, 12s, 15s
                print(f"  ⏸️  {wait_time} saniye bekleniyor, tekrar deneniyor ({retry_count + 1}/{max_retries})...")
                time.sleep(wait_time)
                self.reset_session()
                return self.fetch_mahkeme_listesi(retry_count=retry_count + 1)
            import traceback
            traceback.print_exc()
            return []
    
    def get_pcloud_path(self, decision_data: Dict) -> str:
        """Metadata'dan pCloud path'i oluştur - İstinaf formatı (istinaf.py ile aynı)"""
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
        temp_folder = Path(self.temp_dir) / "istinaf_pcloud"  # istinaf.py ile aynı cache path'i kullan
        for part in path_parts[:-1]:  # Son kısım dosya adı
            temp_folder = temp_folder / part
        temp_folder.mkdir(parents=True, exist_ok=True)
        return temp_folder / path_parts[-1]
    
    def pcloud_download_checkpoint(self, checkpoint_name: str) -> Optional[Path]:
        """pCloud'dan checkpoint dosyasını indir"""
        pcloud_path = f"{self.pcloud_checkpoint_path}/{checkpoint_name}"
        temp_path = Path(self.temp_dir) / "istinafyenicheckpoint" / checkpoint_name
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
        
        # Bozuk dosya kontrolü - eğer dosya corrupted_db_files listesindeyse, pCloud'dan indirme
        if pcloud_path in self.corrupted_db_files:
            # Bozuk dosya, yeni dosya oluştur
            temp_path = self.get_temp_db_path(pcloud_path)
            temp_path.parent.mkdir(parents=True, exist_ok=True)
            return temp_path
        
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
        # Eğer dosya corrupted_db_files listesindeyse, cache'i atla ve yeni dosya oluştur
        if pcloud_path in self.corrupted_db_files:
            # Bozuk dosya, cache'i atla ve yeni dosya oluştur
            temp_path = self.get_temp_db_path(pcloud_path)
            temp_path.parent.mkdir(parents=True, exist_ok=True)
            # Cache'den çıkar
            if pcloud_path in self.db_file_cache:
                del self.db_file_cache[pcloud_path]
            # Eğer dosya varsa, bozuk olabilir, sil
            if temp_path.exists():
                try:
                    temp_path.unlink()
                    with self.print_lock:
                        print(f"  🔄 Bozuk dosya silindi (corrupted_db_files listesinde): {temp_path}")
                except:
                    pass
        else:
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
        try:
            conn = sqlite3.connect(str(temp_path), check_same_thread=False)
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("PRAGMA synchronous=NORMAL")
            self._create_tables(conn)
        except sqlite3.DatabaseError as db_error:
            error_msg = str(db_error).lower()
            is_malformed = ("database disk image is malformed" in error_msg or 
                           "malformed" in error_msg)
            
            if is_malformed:
                # Bozuk veritabanı tespit edildi - yedekten onar
                if pcloud_path not in self.corrupted_db_files:
                    self.corrupted_db_files.append(pcloud_path)
                    with self.print_lock:
                        print(f"  ⚠ Bozuk veritabanı tespit edildi: {pcloud_path}")
                
                # Cache'den çıkar
                if pcloud_path in self.db_file_cache:
                    del self.db_file_cache[pcloud_path]
                
                # Yedek dosyadan onarmayı dene
                backup_dir = temp_path.parent / "backups"
                restored = False
                if backup_dir.exists():
                    # En son yedek dosyayı bul
                    backups = sorted(backup_dir.glob(f"{temp_path.stem}_backup_*.db"), key=lambda p: p.stat().st_mtime, reverse=True)
                    if backups:
                        # En son yedek dosyayı test et
                        latest_backup = backups[0]
                        try:
                            test_conn = sqlite3.connect(f'file:{latest_backup}?mode=ro', uri=True, timeout=5)
                            test_cursor = test_conn.cursor()
                            test_cursor.execute("SELECT 1")
                            test_conn.close()
                            # Yedek dosya sağlam, kopyala ve kullan
                            new_temp_path = self.get_temp_db_path(pcloud_path)
                            new_temp_path.parent.mkdir(parents=True, exist_ok=True)
                            import shutil
                            shutil.copy2(latest_backup, new_temp_path)
                            temp_path = new_temp_path
                            with self.print_lock:
                                print(f"  ✅ Yedek dosyadan onarıldı: {latest_backup.name}")
                            restored = True
                        except Exception as restore_error:
                            with self.print_lock:
                                print(f"  ⚠ Yedek dosya da bozuk: {restore_error}")
                
                # Yedekten onarma başarısızsa yeni dosya oluştur
                if not restored:
                    temp_path = self.get_temp_db_path(pcloud_path)
                    temp_path.parent.mkdir(parents=True, exist_ok=True)
                    with self.print_lock:
                        print(f"  ℹ️  Yeni boş dosya oluşturuluyor (yedek bulunamadı veya bozuk)")
                
                conn = sqlite3.connect(str(temp_path), check_same_thread=False)
                conn.execute("PRAGMA journal_mode=WAL")
                conn.execute("PRAGMA synchronous=NORMAL")
                self._create_tables(conn)
            else:
                # Diğer veritabanı hataları
                raise
        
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
        """URL'nin veritabanında olup olmadığını kontrol et (sadece cache kullanır - hızlı)"""
        if not url:
            return False
        
        # URL'yi temizle (base URL'i çıkar)
        base_url = f"{self.base_url}/"
        if url.startswith(base_url):
            url = url[len(base_url):]
        
        # pcloud_path'i belirle
        pcloud_path = None
        if decision_data:
            try:
                pcloud_path = self.get_pcloud_path(decision_data)
            except:
                return False
        elif result_dict:
            try:
                daire = result_dict.get('daire', '')
                if not daire:
                    return False
                temp_decision_data = {'metadata': {'daire': daire}}
                pcloud_path = self.get_pcloud_path(temp_decision_data)
            except:
                return False
        else:
            # decision_data ve result_dict yoksa kontrol edemeyiz
            return False
        
        # Sadece cache kontrolü (thread-safe) - bu dosya için cache var mı?
        with self.url_cache_lock:
            if pcloud_path in self.url_cache and url in self.url_cache[pcloud_path]:
                return self.url_cache[pcloud_path][url]
        
        # Cache'de yok - False döndür (cache checkpoint'ten yüklendi ve checkpoint pCloud'a yüklendiğinde oluşturuldu)
        # Yani cache'de olmayan URL'ler pCloud'ta da yok
        return False
    
    def load_url_cache_for_pcloud_path(self, pcloud_path: str) -> int:
        """Belirli bir pcloud_path için pCloud'dan tüm URL'leri çek ve cache'e yükle"""
        if not pcloud_path:
            return 0
        
        try:
            # Veritabanını indir veya mevcut olanı kullan
            conn, lock = self.get_db_connection(pcloud_path)
            
            url_count = 0
            with lock:
                cursor = conn.cursor()
                # Tüm URL'leri çek
                cursor.execute("SELECT url FROM decisions")
                rows = cursor.fetchall()
                
                # URL'leri cache'e ekle
                with self.url_cache_lock:
                    if pcloud_path not in self.url_cache:
                        self.url_cache[pcloud_path] = {}
                    
                    base_url = f"{self.base_url}/"
                    for row in rows:
                        if row and row[0]:
                            url = row[0]
                            # Base URL'i çıkar
                            if url.startswith(base_url):
                                url = url[len(base_url):]
                            self.url_cache[pcloud_path][url] = True
                            url_count += 1
            
            with self.print_lock:
                print(f"  ✅ URL cache yüklendi: {pcloud_path} ({url_count} URL)")
            return url_count
            
        except Exception as e:
            with self.print_lock:
                print(f"  ⚠ URL cache yükleme hatası ({pcloud_path}): {e}")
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
        base_url = f"{self.base_url}/"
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
                    # Cache'e kaydet (True) - bu dosya için
                    with self.url_cache_lock:
                        if pcloud_path not in self.url_cache:
                            self.url_cache[pcloud_path] = {}
                        self.url_cache[pcloud_path][check_url] = True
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
                        if not fts_available:
                            # FTS5 başarısız ama ana tabloya kayıt başarılı
                            with self.print_lock:
                                print(f"  ✅ Ana tabloya kaydedildi (FTS5 sonradan oluşturulabilir)")
                        
                        # pCloud'a yükleme listesine ekle (batch yükleme için)
                        if self.pcloud_enabled and pcloud_path:
                            self.dirty_databases.add(pcloud_path)
                        
                        # Cache'e kaydet (True) - bu dosya için
                        with self.url_cache_lock:
                            if pcloud_path not in self.url_cache:
                                self.url_cache[pcloud_path] = {}
                            self.url_cache[pcloud_path][check_url] = True
                        
                        # Başarılı kayıt sonrası retry sayacını sıfırla
                        if pcloud_path in self.db_retry_count:
                            self.db_retry_count[pcloud_path] = 0
                        
                        # Yedekleme kontrolü - her 200 kararda bir
                        with self.backup_lock:
                            if pcloud_path not in self.save_count:
                                self.save_count[pcloud_path] = 0
                            self.save_count[pcloud_path] += 1
                            
                            if self.save_count[pcloud_path] % self.backup_interval == 0:
                                # Yedekleme zamanı
                                with self.print_lock:
                                    db_name = pcloud_path.split('/')[-1] if '/' in pcloud_path else pcloud_path
                                    print(f"  🔄 Yedekleme tetiklendi: {db_name} (Kayıt sayısı: {self.save_count[pcloud_path]})")
                                self.create_backup(pcloud_path, temp_path)
                        
                        return True  # Başarılı - ana tabloya yazıldı
                    else:
                        raise Exception("Ana tabloya yazıldığı doğrulanamadı")
                except Exception as final_check:
                    raise Exception(f"Final doğrulama hatası: {final_check}")
                
        except sqlite3.IntegrityError:
            # Zaten mevcut (unique constraint hatası) - cache'e kaydet (bu dosya için)
            with self.url_cache_lock:
                if pcloud_path and pcloud_path not in self.url_cache:
                    self.url_cache[pcloud_path] = {}
                if pcloud_path:
                    self.url_cache[pcloud_path][check_url] = True
            
            # Başarılı (zaten mevcut) - retry sayacını sıfırla
            if pcloud_path and pcloud_path in self.db_retry_count:
                self.db_retry_count[pcloud_path] = 0
            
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
                                
                                # Başarılı kayıt sonrası retry sayacını sıfırla
                                if pcloud_path in self.db_retry_count:
                                    self.db_retry_count[pcloud_path] = 0
                                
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
                    # Deneme sayacını artır
                    self.db_retry_count[pcloud_path] = self.db_retry_count.get(pcloud_path, 0) + 1
                    retry_count = self.db_retry_count[pcloud_path]
                    
                    # Maksimum deneme sayısını kontrol et
                    if retry_count > self.max_db_retries:
                        with self.print_lock:
                            print(f"  ⚠ Veritabanı {retry_count} kez denendi, başarısız. Veritabanı yeniden oluşturulacak: {pcloud_path}")
                        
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
                                        
                                        # pcloud_path'ten daire bilgisini çıkar
                                        path_parts = pcloud_path.split('/')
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
                                                'pcloud_path': pcloud_path  # Hangi veritabanı için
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
                            
                            # Cache'i temizle
                            if temp_path and temp_path.exists():
                                try:
                                    temp_path.unlink()  # Bozuk dosyayı sil
                                    with self.print_lock:
                                        print(f"  🗑️  Bozuk veritabanı silindi: {temp_path}")
                                except Exception as del_error:
                                    with self.print_lock:
                                        print(f"  ⚠ Bozuk veritabanı silinemedi: {del_error}")
                            
                            # db_file_cache'den çıkar
                            if pcloud_path in self.db_file_cache:
                                del self.db_file_cache[pcloud_path]
                            
                            # Bağlantıları temizle
                            if pcloud_path in self.db_connections:
                                try:
                                    self.db_connections[pcloud_path].close()
                                except:
                                    pass
                                del self.db_connections[pcloud_path]
                                if pcloud_path in self.db_locks:
                                    del self.db_locks[pcloud_path]
                            
                            # URL cache'den bu veritabanındaki URL'leri al ve yeniden indirme listesine ekle
                            cache_urls = []
                            with self.url_cache_lock:
                                if pcloud_path in self.url_cache:
                                    # Cache'deki tüm URL'leri al (True olanlar - veritabanında var)
                                    for url, in_db in self.url_cache[pcloud_path].items():
                                        if in_db:  # Cache'de True olan URL'ler - bu dosyada var
                                            cache_urls.append(url)
                                    
                                    # Cache'i temizle
                                    del self.url_cache[pcloud_path]
                                    with self.print_lock:
                                        print(f"  🔄 Veritabanı cache'i temizlendi ({len(cache_urls)} URL bulundu)")
                            
                            # Cache'deki URL'leri de yeniden indirme listesine ekle (eğer extract_urls başarısız olduysa)
                            if cache_urls:
                                path_parts = pcloud_path.split('/')
                                daire = path_parts[-2] if len(path_parts) >= 2 else ''
                                
                                added_from_cache = 0
                                for url in cache_urls:
                                    failed_info = {
                                        'url': url if url.startswith('getDokuman') else f"getDokuman?id={url}",
                                        'title': f"Yeniden indirilecek (cache): {url[:50]}",
                                        'daire': daire,
                                        'esasNo': '',
                                        'kararNo': '',
                                        'kararTarihi': '',
                                        'durum': '',
                                        'decision_data': None,
                                        'needs_redownload': True,
                                        'pcloud_path': pcloud_path
                                    }
                                    
                                    # Zaten listede yoksa ekle
                                    if failed_info not in self.failed_save_decisions:
                                        self.failed_save_decisions.append(failed_info)
                                        added_from_cache += 1
                                
                                if added_from_cache > 0:
                                    with self.print_lock:
                                        print(f"  ✅ Cache'den {added_from_cache} URL yeniden indirme listesine eklendi")
                        except Exception as cleanup_error:
                            with self.print_lock:
                                print(f"  ⚠ Veritabanı temizleme hatası: {cleanup_error}")
                            
                    # corrupted_db_files listesine ekle
                    if pcloud_path not in self.corrupted_db_files:
                        self.corrupted_db_files.append(pcloud_path)
                    
                    # Deneme sayacını sıfırla (yeniden oluşturuldu)
                    self.db_retry_count[pcloud_path] = 0
                    
                    # Yeni veritabanı oluşturmayı dene
                    try:
                        conn, lock = self.get_db_connection(pcloud_path)
                        with lock:
                            cursor = conn.cursor()
                            # URL zaten varsa atla
                            cursor.execute("SELECT id FROM decisions WHERE url = ?", (check_url,))
                            if cursor.fetchone():
                                # Cache'e kaydet
                                with self.url_cache_lock:
                                    if pcloud_path not in self.url_cache:
                                        self.url_cache[pcloud_path] = {}
                                    self.url_cache[pcloud_path][check_url] = True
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
                                
                                # pCloud'a yükleme listesine ekle
                                if self.pcloud_enabled and pcloud_path:
                                    self.dirty_databases.add(pcloud_path)
                                
                                # Cache'e kaydet
                                with self.url_cache_lock:
                                    if pcloud_path not in self.url_cache:
                                        self.url_cache[pcloud_path] = {}
                                    self.url_cache[pcloud_path][check_url] = True
                                
                                # Başarılı kayıt sonrası retry sayacını sıfırla
                                if pcloud_path in self.db_retry_count:
                                    self.db_retry_count[pcloud_path] = 0
                                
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
                            'pcloud_path': pcloud_path  # Hangi veritabanı için
                        }
                        if failed_info not in self.failed_save_decisions:
                            self.failed_save_decisions.append(failed_info)
                            with self.print_lock:
                                print(f"  📝 Veritabanı hatası olan karar listeye eklendi (Toplam: {len(self.failed_save_decisions)})")
                        return False
                    
                    if pcloud_path in self.db_connections:
                        try:
                            self.db_connections[pcloud_path].close()
                        except:
                            pass
                        del self.db_connections[pcloud_path]
                        if pcloud_path in self.db_locks:
                            del self.db_locks[pcloud_path]
                    
                    # corrupted_db_files listesine ekle
                    if pcloud_path not in self.corrupted_db_files:
                        self.corrupted_db_files.append(pcloud_path)
                        with self.print_lock:
                            print(f"  ⚠ Bozuk veritabanı listeye eklendi: {pcloud_path} [Deneme {retry_count}/{self.max_db_retries}]")
                    
                    # "database disk image is malformed" hatası için veri kurtarma
                    if is_malformed:
                        try:
                            # ÖNCE VERİ KURTARMA DENEMESİ YAP
                            recovered_db_path = None
                            if temp_path and temp_path.exists():
                                with self.print_lock:
                                    print(f"  🔄 Bozuk veritabanından veri kurtarılıyor...")
                                
                                # Veri kurtarma dene
                                recovered_db_path = self.recover_corrupted_database(temp_path, pcloud_path)
                                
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
                            
                            # Cache'i temizle
                            if temp_path and temp_path.exists():
                                try:
                                    temp_path.unlink()  # Bozuk dosyayı sil
                                except:
                                    pass
                            
                            # db_file_cache'den çıkar
                            if pcloud_path in self.db_file_cache:
                                del self.db_file_cache[pcloud_path]
                            
                            # Yeni bir veritabanı oluştur (pcloud_download_file artık corrupted_db_files kontrolü yapıyor)
                            try:
                                # Tekrar kaydetmeyi dene (sadece 1 kez)
                                conn, lock = self.get_db_connection(pcloud_path)
                                with lock:
                                    cursor = conn.cursor()
                                    # URL zaten varsa atla
                                    cursor.execute("SELECT id FROM decisions WHERE url = ?", (check_url,))
                                    if cursor.fetchone():
                                        # Cache'e kaydet (True) - bu dosya için
                                        with self.url_cache_lock:
                                            if pcloud_path not in self.url_cache:
                                                self.url_cache[pcloud_path] = {}
                                            self.url_cache[pcloud_path][check_url] = True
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
                                    
                                    # WAL checkpoint yap (bozulmayı önlemek için)
                                    try:
                                        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
                                    except:
                                        pass
                                    
                                    # Ana tabloya yazıldığını doğrula
                                    inserted_id = cursor.lastrowid
                                    cursor.execute("SELECT id FROM decisions WHERE id = ? AND url = ?", (inserted_id, check_url))
                                    if cursor.fetchone():
                                        with self.print_lock:
                                            print(f"  ✅ Yeni veritabanına başarıyla kaydedildi")
                                        
                                        # pCloud'a yükleme listesine ekle
                                        if self.pcloud_enabled and pcloud_path:
                                            self.dirty_databases.add(pcloud_path)
                                        
                                        # Cache'e kaydet (True) - bu dosya için
                                        with self.url_cache_lock:
                                            if pcloud_path not in self.url_cache:
                                                self.url_cache[pcloud_path] = {}
                                            self.url_cache[pcloud_path][check_url] = True
                                        
                                        # Başarılı kayıt sonrası retry sayacını sıfırla
                                        if pcloud_path in self.db_retry_count:
                                            self.db_retry_count[pcloud_path] = 0
                                        
                                        return True
                            except Exception as retry_error:
                                with self.print_lock:
                                    print(f"  ⚠ Yeni veritabanı oluşturma/tekrar deneme başarısız: {retry_error}")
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
                                if pcloud_path not in self.url_cache:
                                    self.url_cache[pcloud_path] = {}
                                self.url_cache[pcloud_path][check_url] = True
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
                            if pcloud_path not in self.url_cache:
                                self.url_cache[pcloud_path] = {}
                            # Başarıyla kaydedilen tüm URL'leri cache'e ekle
                            for check_url in saved_urls:
                                self.url_cache[pcloud_path][check_url] = True
                        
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
            
            # pCloud'a yüklendikten SONRA checkpoint oluştur
            self.create_checkpoint_after_upload()
    
    def create_backup(self, pcloud_path: str, temp_path: Path):
        """Veritabanı için yedek oluştur"""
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
            
            # Eski yedekleri temizle (son 5 yedek tut)
            backups = sorted(backup_dir.glob(f"{temp_path.stem}_backup_*.db"), key=lambda p: p.stat().st_mtime)
            if len(backups) > 5:
                for old_backup in backups[:-5]:
                    try:
                        old_backup.unlink()
                    except:
                        pass
            
            with self.print_lock:
                db_name = pcloud_path.split('/')[-1] if '/' in pcloud_path else pcloud_path
                print(f"  💾 Yedek oluşturuldu: {db_name} -> {backup_path.name} (Toplam kayıt: {self.save_count.get(pcloud_path, 0)})")
        except Exception as e:
            with self.print_lock:
                print(f"  ⚠ Yedekleme hatası: {e}")
    
    def create_checkpoint_after_upload(self):
        """pCloud'a yükleme sonrası checkpoint oluştur ve yükle"""
        if not self.current_query:
            return  # Query yoksa checkpoint oluşturma
        
        import json
        import os
        from pathlib import Path
        
        with self.checkpoint_lock:
            try:
                checkpoint_data = {
                    'last_page': self.current_page,
                    'total_saved': self.current_total_saved,
                    'total_processed': self.current_total_processed,
                    'query': self.current_query,
                    'skipped_decisions': self.skipped_decisions,
                    'skipped_pages': self.skipped_pages,
                    'failed_save_decisions': self.failed_save_decisions,
                    'corrupted_db_files': self.corrupted_db_files,
                    # url_cache artık checkpoint'e kaydedilmiyor - her kurul/daire başında pCloud'dan çekiliyor
                }
                
                # Checkpoint dosyasını geçici dizine yaz
                checkpoint_name = f"checkpoint_{self.current_query}.json"
                temp_checkpoint = Path(self.temp_dir) / "istinafyenicheckpoint" / checkpoint_name
                temp_checkpoint.parent.mkdir(parents=True, exist_ok=True)
                
                with open(temp_checkpoint, 'w', encoding='utf-8') as f:
                    json.dump(checkpoint_data, f, ensure_ascii=False, indent=2)
                
                # pCloud'a yükle
                if self.pcloud_enabled:
                    pcloud_checkpoint_path = f"{self.pcloud_checkpoint_path}/{checkpoint_name}"
                    with self.pcloud_lock:
                        if self.pcloud_upload_file(temp_checkpoint, pcloud_checkpoint_path):
                            with self.print_lock:
                                print(f"  ✅ Checkpoint pCloud'a yüklendi: {checkpoint_name}")
            except Exception as e:
                with self.print_lock:
                    print(f"  ⚠ Checkpoint oluşturma hatası: {e}")
    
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
    
    def check_and_repair_single_database(self, pcloud_path: str) -> bool:
        """Belirli bir veritabanını kontrol et, bozuk ise kurtar/onar. Başarılı ise True döner"""
        if not self.pcloud_enabled:
            return True
        
        # pCloud'a login ol (gerekirse)
        if not self.pcloud_auth_token:
            if not self.pcloud_login():
                print(f"  ⚠ pCloud'a bağlanılamadı, bozuk dosya kontrolü atlanıyor")
                return True  # Bağlanamazsa devam et
        
        print(f"  🔍 Veritabanı kontrol ediliyor: {pcloud_path.split('/')[-2]}/{pcloud_path.split('/')[-1]}")
        
        try:
            temp_path = self.get_temp_db_path(pcloud_path)
            
            # Dosya var mı kontrol et
            if not temp_path.exists():
                # Dosya yok, pCloud'dan indir
                temp_path = self.pcloud_download_file(pcloud_path)
                if not temp_path or not temp_path.exists():
                    print(f"  ℹ️  Veritabanı bulunamadı, yeni oluşturulacak")
                    return True  # Yeni dosya oluşturulacak
            
            # Dosyayı kontrol et
            try:
                # Hızlı bağlantı testi
                test_conn = sqlite3.connect(f'file:{temp_path}?mode=ro', uri=True, timeout=5)
                test_cursor = test_conn.cursor()
                test_cursor.execute("SELECT 1")
                test_conn.close()
                # Dosya sağlam
                print(f"  ✅ Veritabanı sağlam")
                return True
            except sqlite3.DatabaseError as db_error:
                error_msg = str(db_error).lower()
                is_malformed = ("database disk image is malformed" in error_msg or 
                               "malformed" in error_msg)
                
                if not is_malformed:
                    # Diğer hatalar, devam et
                    print(f"  ⚠ Veritabanı hatası (malformed değil): {db_error}")
                    return True
                
                # Bozuk dosya tespit edildi - yedekten onar
                print(f"  ⚠ Bozuk dosya tespit edildi")
                
                # Yedek dosyadan onarmayı dene
                backup_dir = temp_path.parent / "backups"
                restored = False
                if backup_dir.exists():
                    # En son yedek dosyayı bul
                    backups = sorted(backup_dir.glob(f"{temp_path.stem}_backup_*.db"), key=lambda p: p.stat().st_mtime, reverse=True)
                    if backups:
                        # En son yedek dosyayı test et
                        latest_backup = backups[0]
                        try:
                            test_conn = sqlite3.connect(f'file:{latest_backup}?mode=ro', uri=True, timeout=5)
                            test_cursor = test_conn.cursor()
                            test_cursor.execute("SELECT 1")
                            test_conn.close()
                            # Yedek dosya sağlam, kopyala ve kullan
                            new_path = self.get_temp_db_path(pcloud_path)
                            new_path.parent.mkdir(parents=True, exist_ok=True)
                            import shutil
                            shutil.copy2(latest_backup, new_path)
                            print(f"  ✅ Yedek dosyadan onarıldı: {latest_backup.name}")
                            restored = True
                        except Exception as restore_error:
                            print(f"  ⚠ Yedek dosya da bozuk: {restore_error}")
                
                # corrupted_db_files listesine ekle
                if pcloud_path not in self.corrupted_db_files:
                    self.corrupted_db_files.append(pcloud_path)
                
                if restored:
                    print(f"  ✅ Yedekten onarıldı")
                else:
                    print(f"  ℹ️  Yedek bulunamadı veya bozuk, yeni dosya oluşturulacak")
                return True
                
        except Exception as e:
            print(f"  ⚠ Kontrol hatası: {e}")
            return False
    
    def cleanup(self, close_browser: bool = False):
        """Temizlik işlemleri"""
        # Yükleme thread'ini durdur
        self.upload_thread_running = False
        
        # Kalan dirty_databases'i yükle
        if self.dirty_databases:
            remaining_count = len(self.dirty_databases)
            with self.print_lock:
                print(f"  💾 Kalan {remaining_count} veritabanı yükleniyor...")
            
            try:
                self.upload_dirty_databases()
                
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
    
    def recover_corrupted_database(self, corrupted_path: Path, pcloud_path: str) -> Optional[Path]:
        """Bozuk SQLite veritabanından veri kurtar ve yeni dosyaya kaydet"""
        try:
            recovered_db_path = self.get_temp_db_path(pcloud_path)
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
                    timeout=120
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
                    timeout=120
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
        print("Yargıtay Karar Arama ve Görüntüleme - SQLite + FTS5")
        print("=" * 50)
        print("🚀 Script başlatılıyor...\n")
        
        print("   🔄 Scraper oluşturuluyor...")
        scraper = YargitayScraperSQLite()
        print("   ✓ Scraper oluşturuldu\n")
        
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
            wait_time = retry_count * 5  # 5s, 10s, 15s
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
        
        # Mahkemeleri alfabetik ve numara sırasına göre sırala
        # Önce şehir adına göre, sonra numaraya göre sırala
        def mahkeme_siralama(mahkeme):
            name = mahkeme["name"]
            # Şehir adını çıkar (örn: "İstanbul Bölge Adliye Mahkemesi 7. Hukuk Dairesi" -> "İstanbul")
            sehir_match = re.match(r'^([A-Za-zğüşıöçĞÜŞİÖÇ\s]+?)\s+Bölge', name)
            if sehir_match:
                sehir = sehir_match.group(1).strip()
            else:
                sehir = name
            
            # Numara çıkar (örn: "7. Hukuk Dairesi" -> 7)
            numara_match = re.search(r'(\d+)\.\s*Hukuk', name)
            if numara_match:
                numara = int(numara_match.group(1))
            else:
                numara = 9999  # Numara yoksa en sona
            
            return (sehir, numara)
        
        MAHKEME_LISTESI.sort(key=mahkeme_siralama)
        print(f"  📋 Mahkemeler alfabetik ve numara sırasına göre sıralandı")
        
        # Global checkpoint dosyası - tek bir checkpoint tüm mahkemeler için
        checkpoint_name = "istinafyenicheckpoint.json"
        temp_checkpoint = Path(scraper.temp_dir) / "istinafyenicheckpoint" / checkpoint_name
        checkpoint_file_found = None
        
        # pCloud'dan checkpoint'i indir
        if scraper.pcloud_enabled:
            try:
                downloaded = scraper.pcloud_download_checkpoint(checkpoint_name)
                if downloaded and downloaded.exists():
                    checkpoint_file_found = str(downloaded)
                    print(f"📌 Global checkpoint pCloud'dan yüklendi: {checkpoint_name}")
            except Exception as e:
                print(f"  ⚠ Checkpoint pCloud'dan yüklenemedi: {e}")
        
        # Eğer pCloud'dan yüklenemediyse, geçici dizinde ara
        if not checkpoint_file_found and temp_checkpoint.exists():
            checkpoint_file_found = str(temp_checkpoint)
            print(f"📌 Global checkpoint geçici dizinde bulundu: {checkpoint_file_found}")
        
        # Checkpoint dosyası path'i (kaydetme için - geçici dizin)
        # Her zaman tanımla (exception handler'da kullanılabilmesi için)
        checkpoint_file = str(temp_checkpoint)
            
        # Checkpoint'i yükle ve hangi mahkemeden başlanacağını belirle
        current_mahkeme_index = 0
        start_page = 1
        total_saved = [0]  # Liste olarak tanımla (wait_with_save için)
        total_processed = 0
        mahkemeler_checkpoint = {}  # Her mahkeme için sonkarar bilgileri
        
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
            checkpoint_loaded = False
            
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
                    current_mahkeme_index = checkpoint.get('current_mahkeme_index', 0)
                    start_page = checkpoint.get('last_page', 1) + 1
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
                        print(f"  📍 Kaldığı yer: {current_mahkeme_name}, Sayfa {start_page}")
                    else:
                        print(f"  📍 Kaldığı yer: Mahkeme #{current_mahkeme_index + 1}, Sayfa {start_page}")
                            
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
        
        # Mahkeme listesinden kaldığı yerden başla
        for mahkeme_index in range(current_mahkeme_index, len(MAHKEME_LISTESI)):
            mahkeme = MAHKEME_LISTESI[mahkeme_index]
            mahkeme_name = mahkeme["name"]
            checkpoint_prefix = mahkeme["checkpoint_prefix"]
            
            try:
                print("\n" + "=" * 50)
                print(f"🔍 {mahkeme_name} için indirme başlatılıyor...")
                print("=" * 50)
                
                # Önceki kurul/daire cache'ini temizle
                with scraper.url_cache_lock:
                    scraper.url_cache.clear()
                print(f"  🧹 Önceki cache temizlendi")
                
                # Bu kurul/daire için pCloud path'ini belirle ve URL cache'ini yükle
                # Örnek bir decision_data oluşturarak pcloud_path'i al
                temp_decision_data = {
                    'metadata': {
                        'daire': mahkeme.get('birimHukukMah', '') or mahkeme.get('yargitayMah', '') or mahkeme.get('birimYrgKurulDaire', '') or mahkeme.get('birimYrgHukukDaire', '') or mahkeme.get('birimYrgCezaDaire', '') or mahkeme_name
                    }
                }
                try:
                    pcloud_path = scraper.get_pcloud_path(temp_decision_data)
                    print(f"  📥 {mahkeme_name} için URL cache yükleniyor...")
                    url_count = scraper.load_url_cache_for_pcloud_path(pcloud_path)
                    if url_count > 0:
                        print(f"  ✅ {url_count} URL cache'e yüklendi")
                    else:
                        print(f"  ℹ️  Henüz kayıtlı karar yok, yeni veritabanı oluşturulacak")
                except Exception as e:
                    print(f"  ⚠ URL cache yükleme hatası: {e}")
                    # Devam et, cache olmadan da çalışır
                
                # Bu mahkeme için checkpoint bilgilerini al
                mahkeme_checkpoint = mahkemeler_checkpoint.get(checkpoint_prefix, {})
                sonkarar_id = mahkeme_checkpoint.get('sonkarar', None)
                mahkeme_last_page = mahkeme_checkpoint.get('last_page', 1)
                
                # En yeni kararı kontrol et (desc ile sorgulama - en yeni karar ilk sırada)
                print(f"  🔍 En yeni karar kontrol ediliyor (desc sıralama ile)...")
                latest_decision_id = scraper.get_latest_decision_id(mahkeme)
                
                if latest_decision_id:
                    print(f"  📌 En yeni karar ID: {latest_decision_id}")
                    
                    # En yeni kararın URL'ini oluştur ve cache'de kontrol et
                    latest_decision_url = f"{scraper.base_url}/getDokuman?id={latest_decision_id}"
                    # Geçici bir result_dict oluştur (cache kontrolü için)
                    temp_result_dict = {
                        'daire': mahkeme.get('birimHukukMah', '') or mahkeme.get('name', '')
                    }
                    
                    # Cache'de kontrol et
                    is_in_cache = scraper.check_url_in_db(latest_decision_url, result_dict=temp_result_dict)
                    
                    if is_in_cache:
                        print(f"  ✅ En yeni karar cache'de mevcut, bu mahkeme tamamlanmış")
                        print(f"  ⏭️  Bir sonraki mahkemeye geçiliyor...\n")
                        continue
                    else:
                        print(f"  🔄 En yeni karar cache'de yok, yeni kararlar var")
                        # Checkpoint'teki sayfadan devam et (asc ile eskiden yeniye sıralama)
                        if sonkarar_id:
                            print(f"  📌 Checkpoint'teki son karar ID: {sonkarar_id}")
                            start_page = mahkeme_last_page if mahkeme_last_page > 1 else 1
                        else:
                            print(f"  📌 İlk kez işleniyor, baştan başlanıyor...")
                            start_page = 1
                else:
                    print(f"  ⚠ En yeni karar alınamadı, kaldığı yerden devam ediliyor...")
                    # Checkpoint'teki sayfadan devam et
                    if mahkeme_index != current_mahkeme_index:
                        start_page = 1
                    else:
                        start_page = mahkeme_last_page if mahkeme_last_page > 1 else 1
                
                if mahkeme_index != current_mahkeme_index:
                    print(f"📌 Yeni mahkeme başlatılıyor, sayfa {start_page}'den başlanıyor...")
                else:
                    print(f"📌 Kaldığı yerden devam ediliyor: Sayfa {start_page}")
                
                # Ana indirme döngüsüne geç
                query = "karar"  # Arama kelimesi her zaman "karar"
                page = start_page
                page_size = 10  # Sayfa başına sonuç sayısı
                max_results = None  # Limit yok
                empty_page_count = 0  # Üst üste boş sayfa sayacı
                last_save_time = time.time()  # Son toplu kayıt zamanı
                page_retry_count = {}  # Sayfa başına deneme sayacı (sadece log için, limit yok)
                
                print(f"\n📥 Sonuçlar alınıyor... (Sayfa {start_page}'den başlanıyor)")
                
                # Ana indirme döngüsü - boş sayfa gelene kadar devam et
                while True:
                    # Sayfa bilgilerini göster
                    print(f"\n📄 Sayfa {page} işleniyor...")
                    
                    # Debug: Sayfa numarasını kontrol et
                    print(f"  🔍 Debug: API'ye gönderilen sayfa numarası: {page}")
                    
                    # Sayfa sonuçlarını al
                    json_response = scraper.get_search_results(query, page=page, page_size=page_size, mahkeme_info=mahkeme)
                    
                    if not json_response:
                        page_retry_count[page] = page_retry_count.get(page, 0) + 1
                        current_retry = page_retry_count[page]
                        
                        print(f"  ⚠ Sayfa {page} alınamadı veya boş döndü (null veya captcha olabilir) [Deneme {current_retry}]")
                        print(f"  ⏸️  10 saniye bekleniyor (bekleyen kararlar kaydediliyor), sonra tekrar denenecek...")
                        scraper.wait_with_save(10, total_saved=total_saved)
                        
                        # Session'ı yeniden başlat
                        scraper.reset_session()
                        
                        print(f"  🔄 Sayfa {page} tekrar deneniyor...")
                        # Aynı sayfayı tekrar dene, bir sonraki sayfaya geçme
                        # Artık retry limiti yok, sadece sayfa bitiş kontrolü ile durulacak
                        continue
                    
                    # Parse et
                    page_results, records_total, records_filtered = scraper.parse_results(json_response)
                    
                    # Toplam karar sayısını göster
                    if page == start_page:
                        print(f"  📊 Toplam karar sayısı: recordsTotal={records_total}, recordsFiltered={records_filtered}")
                    
                    # Debug: API'den dönen sonuç sayısını kontrol et
                    if page == start_page or (page - start_page) % 10 == 0:
                        print(f"  🔍 Debug: pageSize={page_size}, API'den dönen sonuç sayısı={len(page_results)}, recordsTotal={records_total}, recordsFiltered={records_filtered}")
                    
                    # Sayfa bitiş kontrolü: recordsFiltered ve page_size kullanarak maksimum sayfa sayısını hesapla
                    # ÖNEMLİ: Bu kontrolü sayfa sonuçları geldikten hemen sonra yap
                    # Eğer records_filtered None veya 0 ise, önceki başarılı sayfadan gelen değeri kullan
                    if records_filtered is None or records_filtered <= 0:
                        # Önceki başarılı sayfadan gelen records_filtered değerini kullan
                        # Eğer hiç başarılı sayfa yoksa, bu sayfayı atla ve bir sonraki mahkemeye geç
                        print(f"  ⚠ Sayfa {page}: recordsFiltered geçersiz (None veya 0), bu sayfa atlanıyor")
                        # Eğer bu ilk sayfa ise ve records_filtered yoksa, mahkemeyi atla
                        if page == start_page:
                            print(f"  ⚠ İlk sayfa geçersiz, mahkeme atlanıyor")
                            break
                        # Eğer bu ilk sayfa değilse, önceki başarılı sayfadan gelen max_page'i kullan
                        # Ancak bu durumda da sayfa numarası çok büyükse dur
                        if page > 100:  # Güvenlik kontrolü: 100 sayfadan fazla gitme
                            print(f"  ⚠ Sayfa numarası çok büyük ({page}), mahkeme atlanıyor")
                            break
                        continue  # Bu sayfayı atla, bir sonraki sayfaya geç
                    
                    # records_filtered geçerli, sayfa bitiş kontrolünü yap
                    if page_size > 0:
                        import math
                        max_page = math.ceil(records_filtered / page_size)
                        # Eğer şu anki sayfa maksimum sayfadan büyükse dur
                        if page > max_page:
                            print(f"  ✅ Tüm sayfalar işlendi (recordsFiltered: {records_filtered}, pageSize: {page_size}, Maksimum sayfa: {max_page}, Şu anki sayfa: {page}), mahkeme tamamlandı")
                            break  # Döngüden çık, bir sonraki mahkemeye geç
                        # Eğer şu anki sayfa maksimum sayfaya eşitse ve sonuç yoksa da dur
                        if page == max_page and len(page_results) == 0:
                            print(f"  ✅ Son sayfa ({max_page}) boş (recordsFiltered: {records_filtered}), mahkeme tamamlandı")
                            break  # Döngüden çık, bir sonraki mahkemeye geç
                    
                    # Mükerrerlik kontrolü: Sayfadaki tüm kararlar URL cache'de var mı kontrol et
                    # Eğer sayfadaki tüm kararlar zaten kaydedilmişse, döngüden çık (optimizasyon)
                    # ID kontrolü yapılmıyor - arada atlanan kararlar için URL cache kontrolü yeterli
                    if len(page_results) > 0:
                        all_saved = True
                        for r in page_results:
                            if not scraper.check_url_in_db(r['url'], result_dict=r):
                                all_saved = False
                                break
                        
                        if all_saved:
                            print(f"  ✅ Sayfadaki tüm kararlar URL cache'de mevcut, mahkeme tamamlandı")
                            break  # Döngüden çık, bir sonraki mahkemeye geç
                    
                    if not page_results:
                        page_retry_count[page] = page_retry_count.get(page, 0) + 1
                        current_retry = page_retry_count[page]
                        
                        print(f"  ⚠ Sayfa {page}'de sonuç yok (null veya captcha olabilir) [Deneme {current_retry}]")
                        print(f"  ⏸️  10 saniye bekleniyor (bekleyen kararlar kaydediliyor), sonra tekrar denenecek...")
                        scraper.wait_with_save(10, total_saved=total_saved)
                        
                        # Session'ı yeniden başlat
                        scraper.reset_session()
                        
                        print(f"  🔄 Sayfa {page} tekrar deneniyor...")
                        # Aynı sayfayı tekrar dene, bir sonraki sayfaya geçme
                        # Artık retry limiti yok, sadece sayfa bitiş kontrolü ile durulacak
                        continue
                    
                    # Başarılı oldu, sayacı temizle
                    page_retry_count.pop(page, None)
                    
                    print(f"  ✓ Sayfa {page}: {len(page_results)} sonuç bulundu")
                    
                    # Üst üste boş sayfa kontrolü
                    if len(page_results) == 0:
                        empty_page_count += 1
                        if empty_page_count >= 3:  # 3 boş sayfa yeterli
                            print(f"  ⚠ Üst üste {empty_page_count} boş sayfa geldi, döngü sonlandırılıyor...")
                            break
                    else:
                        empty_page_count = 0  # Sonuç varsa sayacı sıfırla
                    
                    # Sayfa bitiş kontrolü: recordsFiltered ve page_size kullanarak maksimum sayfa sayısını hesapla
                    # ÖNEMLİ: recordsFiltered=16 ve pageSize=10 ise, maksimum 2 sayfa olmalı (ceil(16/10)=2)
                    # 3. sayfaya geçmemeli!
                    # Eğer records_filtered None veya 0 ise, önceki başarılı sayfadan gelen değeri kullan
                    if records_filtered is None or records_filtered <= 0:
                        # Önceki başarılı sayfadan gelen records_filtered değerini kullan
                        # Eğer hiç başarılı sayfa yoksa, bu sayfayı atla ve bir sonraki mahkemeye geç
                        print(f"  ⚠ Sayfa {page}: recordsFiltered geçersiz (None veya 0), bu sayfa atlanıyor")
                        # Eğer bu ilk sayfa ise ve records_filtered yoksa, mahkemeyi atla
                        if page == start_page:
                            print(f"  ⚠ İlk sayfa geçersiz, mahkeme atlanıyor")
                            break
                        # Eğer bu ilk sayfa değilse, önceki başarılı sayfadan gelen max_page'i kullan
                        # Ancak bu durumda da sayfa numarası çok büyükse dur
                        if page > 100:  # Güvenlik kontrolü: 100 sayfadan fazla gitme
                            print(f"  ⚠ Sayfa numarası çok büyük ({page}), mahkeme atlanıyor")
                            break
                        continue  # Bu sayfayı atla, bir sonraki sayfaya geç
                    
                    # records_filtered geçerli, sayfa bitiş kontrolünü yap
                    if page_size > 0:
                        import math
                        max_page = math.ceil(records_filtered / page_size)
                        # Eğer şu anki sayfa maksimum sayfadan büyükse dur
                        if page > max_page:
                            print(f"  ✅ Tüm sayfalar işlendi (recordsFiltered: {records_filtered}, pageSize: {page_size}, Maksimum sayfa: {max_page}, Şu anki sayfa: {page}), mahkeme tamamlandı")
                            break  # Döngüden çık, bir sonraki mahkemeye geç
                        # Eğer şu anki sayfa maksimum sayfaya eşitse ve sonuç yoksa da dur
                        if page == max_page and len(page_results) == 0:
                            print(f"  ✅ Son sayfa ({max_page}) boş (recordsFiltered: {records_filtered}), mahkeme tamamlandı")
                            break  # Döngüden çık, bir sonraki mahkemeye geç
                    
                    # Mükerrerlik kontrolü: Sayfadaki tüm kararlar URL cache'de var mı kontrol et
                    # Eğer sayfadaki tüm kararlar zaten kaydedilmişse, döngüden çık (optimizasyon)
                    if len(page_results) > 0:
                        all_saved = True
                        for r in page_results:
                            if not scraper.check_url_in_db(r['url'], result_dict=r):
                                all_saved = False
                                break
                        
                        if all_saved:
                            print(f"  ✅ Sayfadaki tüm kararlar URL cache'de mevcut, mahkeme tamamlandı")
                            break
                    
                    # Kararları indir
                    # Önce mevcut olanları filtrele (sadece URL cache kontrolü - her URL için tek tek kontrol)
                    print(f"  🔍 {len(page_results)} karar URL cache'den kontrol ediliyor...")
                    results_to_download = []
                    for r in page_results:
                        if max_results and total_processed >= max_results:
                            break
                        
                        # URL cache kontrolü - her URL için tek tek kontrol (ID kontrolü yapılmıyor, arada atlanan kararlar için)
                        if not scraper.check_url_in_db(r['url'], result_dict=r):
                            results_to_download.append(r)
                        else:
                            print(f"  ⏭️  Zaten mevcut (URL cache): {r['title'][:50]}...")
                            total_processed += 1
                    
                    # Sıralı indirme
                    if results_to_download:
                        print(f"  🔄 {len(results_to_download)} karar sıralı olarak indiriliyor...")
                        completed_count = 0
                        for result in results_to_download:
                            try:
                                decision_detail = scraper.get_decision_detail(result['url'])
                            except Exception as e:
                                print(f"  ✗ İndirme hatası: {e}")
                                total_processed += 1
                                continue
                            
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
                                if skipped_info not in scraper.skipped_decisions:
                                    scraper.skipped_decisions.append(skipped_info)
                                total_processed += 1
                                # Hata durumunda sayfa bitiş kontrolü yap
                                # Eğer tüm kararlar hata veriyorsa ve maksimum sayfaya ulaşıldıysa dur
                                # ADALET_RUNTIME_EXCEPTION hatası genellikle sayfa numarası çok büyük olduğunda oluşur
                                if records_filtered and records_filtered > 0 and page_size > 0:
                                    import math
                                    max_page = math.ceil(records_filtered / page_size)
                                    if page >= max_page:
                                        print(f"  ⚠ Sayfa {page} maksimum sayfaya ulaştı ({max_page}) ve tüm kararlar hata veriyor, mahkeme tamamlandı")
                                        break  # İç döngüden çık
                                # Eğer sayfa numarası çok büyükse (örneğin 50'den fazla), muhtemelen sayfa bitiş kontrolü çalışmadı
                                elif page > 50:
                                    print(f"  ⚠ Sayfa {page} çok büyük ve kararlar hata veriyor (muhtemelen sayfa bitiş kontrolü çalışmadı), mahkeme atlanıyor")
                                    break  # İç döngüden çık
                                continue  # None döndüğünde completed_count artırma
                            
                            # Başarılı indirme - completed_count artır
                            completed_count += 1
                            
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
                            
                            saved = False
                            max_save_retries = 3
                            save_retry_count = 0
                            while not saved and save_retry_count < max_save_retries:
                                try:
                                    # decision_detail içinde url varsa onu kullan, yoksa result'tan al
                                    url_to_save = decision_detail.get('url') or result.get('url', '')
                                    saved = scraper.save_to_sqlite(decision_detail, url=url_to_save)
                                    if saved:
                                        total_saved[0] += 1
                                        # Son karar ID'sini güncelle (result'tan ID al)
                                        current_decision_id = result.get('id', '')
                                        if current_decision_id:
                                            sonkarar_id = current_decision_id
                                            # Checkpoint'teki mahkemeler dict'ini güncelle
                                            if checkpoint_prefix not in mahkemeler_checkpoint:
                                                mahkemeler_checkpoint[checkpoint_prefix] = {}
                                            mahkemeler_checkpoint[checkpoint_prefix]['sonkarar'] = sonkarar_id
                                            mahkemeler_checkpoint[checkpoint_prefix]['last_page'] = max(1, page - 21)  # 20 sayfa geriye al (güvenlik için)
                                    else:
                                        # Kayıt başarısız, tekrar dene
                                        save_retry_count += 1
                                        if save_retry_count < max_save_retries:
                                            print(f"  ⚠ Kayıt başarısız, tekrar deneniyor ({save_retry_count}/{max_save_retries})...")
                                            time.sleep(2)  # 2 saniye bekle
                                except Exception as save_error:
                                    save_retry_count += 1
                                    print(f"  ✗ Kayıt hatası: {save_error}")
                                    if save_retry_count < max_save_retries:
                                        print(f"  ⏸️  {save_retry_count}/{max_save_retries} tekrar deneniyor...")
                                        time.sleep(2)
                                    else:
                                        # Max retry sayısına ulaşıldı, failed_save_decisions'a ekle
                                        failed_info = {
                                            'url': result.get('url', ''),
                                            'title': result.get('title', ''),
                                            'daire': result.get('daire', ''),
                                            'esasNo': result.get('esasNo', ''),
                                            'kararNo': result.get('kararNo', ''),
                                            'kararTarihi': result.get('kararTarihi', ''),
                                            'durum': f'kayit_hatasi: {str(save_error)[:100]}'
                                        }
                                        if failed_info not in scraper.failed_save_decisions:
                                            scraper.failed_save_decisions.append(failed_info)
                            
                            total_processed += 1
                            
                            # Her 50 kararda bir checkpoint kaydet ve pCloud'a yükle
                            if total_processed % 50 == 0:
                                # Önce dirty databases'leri pCloud'a yükle
                                if scraper.pcloud_enabled:
                                    print(f"  💾 {total_processed} karar işlendi, dirty databases pCloud'a yükleniyor...")
                                    scraper.upload_dirty_databases()
                                
                                # Checkpoint kaydet
                                checkpoint_data = {
                                    'current_mahkeme_index': mahkeme_index,
                                    'current_mahkeme_name': mahkeme_name,
                                    'current_checkpoint_prefix': checkpoint_prefix,
                                    'last_page': page,
                                    'total_saved': total_saved[0],
                                    'total_processed': total_processed,
                                    'skipped_decisions': scraper.skipped_decisions[-1000:] if len(scraper.skipped_decisions) > 1000 else scraper.skipped_decisions,  # Son 1000
                                    'skipped_pages': scraper.skipped_pages,
                                    'failed_save_decisions': scraper.failed_save_decisions[-1000:] if len(scraper.failed_save_decisions) > 1000 else scraper.failed_save_decisions,  # Son 1000
                                    'corrupted_db_files': scraper.corrupted_db_files,
                                    'mahkemeler': mahkemeler_checkpoint
                                    # url_cache artık checkpoint'e kaydedilmiyor - her kurul/daire başında pCloud'dan çekiliyor
                                }
                                checkpoint_name = "istinafyenicheckpoint.json"
                                temp_checkpoint.parent.mkdir(parents=True, exist_ok=True)
                                with open(checkpoint_file, 'w', encoding='utf-8') as f:
                                    json.dump(checkpoint_data, f, ensure_ascii=False, indent=2)
                                
                                # pCloud'a yükle
                                if scraper.pcloud_enabled:
                                    pcloud_checkpoint_path = f"{scraper.pcloud_checkpoint_path}/{checkpoint_name}"
                                    with scraper.pcloud_lock:
                                        scraper.pcloud_upload_file(temp_checkpoint, pcloud_checkpoint_path)
                        
                        print(f"  ✅ {completed_count} karar işlendi")
                    
                    # Bir sonraki sayfaya geçmeden önce sayfa bitiş kontrolü yap
                    # Eğer maksimum sayfaya ulaşıldıysa dur
                    # Eğer records_filtered None veya 0 ise, sayfa numarası çok büyükse dur
                    if records_filtered is None or records_filtered <= 0:
                        # Sayfa numarası çok büyükse dur (güvenlik kontrolü)
                        if page > 100:
                            print(f"  ⚠ Sayfa numarası çok büyük ({page}) ve recordsFiltered geçersiz, mahkeme atlanıyor")
                            break
                    elif page_size > 0:
                        import math
                        max_page = math.ceil(records_filtered / page_size)
                        if page >= max_page:
                            print(f"  ✅ Son sayfa işlendi (recordsFiltered: {records_filtered}, pageSize: {page_size}, Maksimum sayfa: {max_page}), mahkeme tamamlandı")
                            break  # Döngüden çık, bir sonraki mahkemeye geç
                    
                    # Bir sonraki sayfaya geç (sadece sayfa bitiş kontrolü geçildiyse)
                    old_page = page
                    page += 1
                    print(f"  🔍 Debug: Sayfa artırıldı: {old_page} -> {page}")
                
                # Mahkeme tamamlandı, checkpoint'i güncelle ve bir sonraki mahkemeye geç
                # Son karar ID'sini güncelle (eğer varsa)
                if checkpoint_prefix not in mahkemeler_checkpoint:
                    mahkemeler_checkpoint[checkpoint_prefix] = {}
                # En son kaydedilen kararın ID'sini al (eğer varsa)
                if 'sonkarar_id' in locals() and sonkarar_id:
                    mahkemeler_checkpoint[checkpoint_prefix]['sonkarar'] = sonkarar_id
                mahkemeler_checkpoint[checkpoint_prefix]['last_page'] = max(1, page - 21)  # 20 sayfa geriye al (güvenlik için)
                
                checkpoint_data = {
                    'current_mahkeme_index': mahkeme_index + 1,  # Bir sonraki mahkeme
                    'current_mahkeme_name': '',
                    'current_checkpoint_prefix': '',
                    'last_page': 1,  # Yeni mahkeme için sayfa 1'den başla
                    'total_saved': total_saved[0] if isinstance(total_saved, list) else total_saved,
                    'total_processed': total_processed,
                    'skipped_decisions': scraper.skipped_decisions,
                    'skipped_pages': scraper.skipped_pages,
                    'failed_save_decisions': scraper.failed_save_decisions,
                    'corrupted_db_files': scraper.corrupted_db_files,
                    'mahkemeler': mahkemeler_checkpoint
                    # url_cache artık checkpoint'e kaydedilmiyor - her kurul/daire başında pCloud'dan çekiliyor
                }
                checkpoint_name = "istinafyenicheckpoint.json"
                temp_checkpoint.parent.mkdir(parents=True, exist_ok=True)
                with open(checkpoint_file, 'w', encoding='utf-8') as f:
                    json.dump(checkpoint_data, f, ensure_ascii=False, indent=2)
                
                # pCloud'a yükle
                if scraper.pcloud_enabled:
                    pcloud_checkpoint_path = f"{scraper.pcloud_checkpoint_path}/{checkpoint_name}"
                    with scraper.pcloud_lock:
                        scraper.pcloud_upload_file(temp_checkpoint, pcloud_checkpoint_path)
                
                # Mahkeme tamamlandı, dirty databases'leri pCloud'a yükle ve checkpoint kaydet
                if scraper.pcloud_enabled:
                    print(f"  💾 {mahkeme_name} tamamlandı, dirty databases pCloud'a yükleniyor...")
                    scraper.upload_dirty_databases()
                
                # Cache'i temizle (bir sonraki kurul/daire için)
                with scraper.url_cache_lock:
                    scraper.url_cache.clear()
                print(f"  🧹 Cache temizlendi (bir sonraki kurul/daire için)")
                
                # Final checkpoint kaydet
                checkpoint_data = {
                    'current_mahkeme_index': mahkeme_index + 1,  # Bir sonraki mahkeme
                    'current_mahkeme_name': '',
                    'current_checkpoint_prefix': '',
                    'last_page': 1,  # Yeni mahkeme için sayfa 1'den başla
                    'total_saved': total_saved[0] if isinstance(total_saved, list) else total_saved,
                    'total_processed': total_processed,
                    'skipped_decisions': scraper.skipped_decisions,
                    'skipped_pages': scraper.skipped_pages,
                    'failed_save_decisions': scraper.failed_save_decisions,
                    'corrupted_db_files': scraper.corrupted_db_files
                    # url_cache artık checkpoint'e kaydedilmiyor - her kurul/daire başında pCloud'dan çekiliyor
                }
                checkpoint_name = "checkpoint_global.json"
                temp_checkpoint.parent.mkdir(parents=True, exist_ok=True)
                with open(checkpoint_file, 'w', encoding='utf-8') as f:
                    json.dump(checkpoint_data, f, ensure_ascii=False, indent=2)
                
                # pCloud'a yükle
                if scraper.pcloud_enabled:
                    pcloud_checkpoint_path = f"{scraper.pcloud_checkpoint_path}/{checkpoint_name}"
                    with scraper.pcloud_lock:
                        scraper.pcloud_upload_file(temp_checkpoint, pcloud_checkpoint_path)
                
                print(f"\n✅ {mahkeme_name} tamamlandı, bir sonraki mahkemeye geçiliyor...")
                current_mahkeme_index = mahkeme_index + 1
                start_page = 1  # Yeni mahkeme için sayfa 1'den başla
                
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
                
                # Dirty databases'leri pCloud'a yükle
                if scraper.pcloud_enabled:
                    print(f"  💾 Durdurulma durumunda dirty databases pCloud'a yükleniyor...")
                    scraper.upload_dirty_databases()
                
                # Final checkpoint kaydet
                checkpoint_data = {
                    'current_mahkeme_index': mahkeme_index,
                    'current_mahkeme_name': mahkeme_name,
                    'current_checkpoint_prefix': checkpoint_prefix,
                    'last_page': max(1, (page - 21) if 'page' in locals() else max(1, start_page - 21)),  # 20 sayfa geriye al (güvenlik için)
                    'total_saved': total_saved[0] if isinstance(total_saved, list) else total_saved,
                    'total_processed': total_processed if 'total_processed' in locals() else 0,
                    'skipped_decisions': scraper.skipped_decisions,
                    'skipped_pages': scraper.skipped_pages,
                    'failed_save_decisions': scraper.failed_save_decisions,
                    'corrupted_db_files': scraper.corrupted_db_files
                    # url_cache artık checkpoint'e kaydedilmiyor - her kurul/daire başında pCloud'dan çekiliyor
                }
                checkpoint_name = "checkpoint_global.json"
                temp_checkpoint.parent.mkdir(parents=True, exist_ok=True)
                with open(checkpoint_file, 'w', encoding='utf-8') as f:
                    json.dump(checkpoint_data, f, ensure_ascii=False, indent=2)
                
                # pCloud'a yükle
                if scraper.pcloud_enabled:
                    pcloud_checkpoint_path = f"{scraper.pcloud_checkpoint_path}/{checkpoint_name}"
                    with scraper.pcloud_lock:
                        scraper.pcloud_upload_file(temp_checkpoint, pcloud_checkpoint_path)
                
                print(f"\n📌 Checkpoint kaydedildi: {mahkeme_name}, Sayfa {checkpoint_data['last_page']}")
                raise
            
            except Exception as e:
                print(f"\n✗ {mahkeme_name} için hata oluştu: {e}")
                import traceback
                traceback.print_exc()
                
                # Hata durumunda dirty databases'leri yükle ve checkpoint kaydet
                try:
                    if scraper.pcloud_enabled:
                        print(f"  💾 Hata durumunda dirty databases pCloud'a yükleniyor...")
                        scraper.upload_dirty_databases()
                    
                    # Checkpoint kaydet
                    checkpoint_data = {
                        'current_mahkeme_index': mahkeme_index,
                        'current_mahkeme_name': mahkeme_name,
                        'current_checkpoint_prefix': checkpoint_prefix if 'checkpoint_prefix' in locals() else '',
                        'last_page': page - 1 if 'page' in locals() else start_page - 1,
                        'total_saved': total_saved[0] if isinstance(total_saved, list) else total_saved if 'total_saved' in locals() else 0,
                        'total_processed': total_processed if 'total_processed' in locals() else 0,
                        'skipped_decisions': scraper.skipped_decisions,
                        'skipped_pages': scraper.skipped_pages,
                        'failed_save_decisions': scraper.failed_save_decisions,
                        'corrupted_db_files': scraper.corrupted_db_files,
                        'url_cache': scraper.url_cache
                    }
                    checkpoint_name = "checkpoint_global.json"
                    temp_checkpoint.parent.mkdir(parents=True, exist_ok=True)
                    with open(checkpoint_file, 'w', encoding='utf-8') as f:
                        json.dump(checkpoint_data, f, ensure_ascii=False, indent=2)
                    
                    # pCloud'a yükle
                    if scraper.pcloud_enabled:
                        pcloud_checkpoint_path = f"{scraper.pcloud_checkpoint_path}/{checkpoint_name}"
                        with scraper.pcloud_lock:
                            scraper.pcloud_upload_file(temp_checkpoint, pcloud_checkpoint_path)
                except Exception as checkpoint_error:
                    print(f"  ⚠ Checkpoint kaydetme hatası: {checkpoint_error}")
                
                # Bir sonraki mahkemeye geç
                current_mahkeme_index = mahkeme_index + 1
                start_page = 1
                continue
            # Queue'daki kalan kararları kaydet
            if len(scraper.pending_saves) > 0:
                print(f"\n💾 Queue'daki kalan {len(scraper.pending_saves)} karar kaydediliyor...")
                batch_items = scraper.pending_saves[:]
                scraper.pending_saves.clear()
                saved_count = scraper.save_pending_batch(batch_items)
                print(f"  ✓ {saved_count} karar kaydedildi")
            scraper.cleanup()
            print("\n✅ Temizlik yapıldı, script sonlandırıldı.")
    
    except Exception as e:
        print(f"\n✗ Kritik hata: {e}")
        import traceback
        traceback.print_exc()
        # Checkpoint kaydet (hata durumunda)
        try:
            if 'scraper' in locals() and 'checkpoint_file' in locals():
                checkpoint_data = {
                    'current_mahkeme_index': mahkeme_index if 'mahkeme_index' in locals() else current_mahkeme_index if 'current_mahkeme_index' in locals() else 0,
                    'current_mahkeme_name': mahkeme_name if 'mahkeme_name' in locals() else current_mahkeme_name if 'current_mahkeme_name' in locals() else '',
                    'current_checkpoint_prefix': checkpoint_prefix if 'checkpoint_prefix' in locals() else '',
                    'last_page': max(1, (page - 20) if 'page' in locals() else (max(1, start_page - 20) if 'start_page' in locals() else 1)),  # 20 sayfa geriye al (güvenlik için)
                    'total_saved': total_saved[0] if 'total_saved' in locals() and isinstance(total_saved, list) and len(total_saved) > 0 else total_saved if 'total_saved' in locals() else 0,
                    'total_processed': total_processed if 'total_processed' in locals() else 0,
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

