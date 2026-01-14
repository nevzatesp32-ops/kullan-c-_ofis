"""
LEXPERA İçtihat Arama ve Görüntüleme Scripti - SQLite + FTS5 Versiyonu
- Kararları SQLite veritabanına kaydeder (FTS5 ile hızlı arama)
- Mahkeme türü + mahkeme bazlı sharding (her mahkeme için ayrı DB)
- Standalone script ile uyumlu klasör yapısı mantığı
- HTML görüntüleme web sitesinde dinamik olarak yapılacak (disk alanından tasarruf)
"""
from playwright.sync_api import sync_playwright
import requests
import json
from bs4 import BeautifulSoup
import os
import sqlite3
import re
from typing import List, Dict, Optional
from pathlib import Path
import threading
import queue
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime

class IctihatScraperSQLite:
    def __init__(self):
        import sys
        sys.stdout.flush()
        
        self.base_url = "https://www.lexpera.com.tr"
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
        
        self.browser_context_path = "./browser_context"
        self.archive_path = r"P:\EVG_data"  # Checkpoint dosyaları için (standalone script ile aynı)
        self.html_path = r"P:\EVG_data\kararlar\html"  # HTML dosyalarının kaydedileceği dizin
        self.db_base_path = r"P:\EVG_data\ictihat"  # SQLite DB'lerin kaydedileceği dizin (yargitay/danistay klasör yapısı ile)
        self.playwright = None
        self.context = None
        self.browser = None
        self.fetch_legislation = False
        self.cookies = None
        self.playwright_instance = None
        
        # DB bağlantıları cache (thread-safe)
        self.db_connections = {}
        self.db_locks = {}  # Her DB için ayrı lock
        
        print("   [DEBUG] Session headers ayarlanıyor...")
        sys.stdout.flush()
        # Session headers
        self.session.headers.update({
            'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/142.0.0.0 Safari/537.36',
            'Accept': 'application/json, text/html, */*',
            'Accept-Language': 'tr-TR,tr;q=0.9,en-US;q=0.8,en;q=0.7',
            'Content-Type': 'application/json; charset=UTF-8',
            'Origin': 'https://www.lexpera.com.tr',
            'Referer': 'https://www.lexpera.com.tr/ictihat/arama',
            'X-Requested-With': 'XMLHttpRequest'
        })
        
        print("   [DEBUG] Klasörler oluşturuluyor...")
        sys.stdout.flush()
        print(f"   [DEBUG] db_base_path: {self.db_base_path}")
        sys.stdout.flush()
        print(f"   [DEBUG] html_path: {self.html_path}")
        sys.stdout.flush()
        
        # DB ve HTML klasörlerini oluştur - Timeout ile
        # threading zaten dosyanın başında import edilmiş
        
        def create_dir_with_timeout(path, timeout=5):
            """Klasör oluşturmayı timeout ile yap"""
            result = [None]
            exception = [None]
            
            def create():
                try:
                    # Önce var mı kontrol et
                    if os.path.exists(path) and os.path.isdir(path):
                        print(f"   [DEBUG] Klasör zaten var: {path}")
                        sys.stdout.flush()
                        result[0] = True
                        return
                    # Klasörü oluştur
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
        
        try:
            print("   [DEBUG] db_base_path kontrol ediliyor/oluşturuluyor...")
            sys.stdout.flush()
            create_dir_with_timeout(self.db_base_path, timeout=5)
            
            print("   [DEBUG] html_path kontrol ediliyor/oluşturuluyor...")
            sys.stdout.flush()
            create_dir_with_timeout(self.html_path, timeout=5)
            
            print("   [DEBUG] Klasör kontrolü tamamlandı")
            sys.stdout.flush()
        except Exception as e:
            print(f"   ⚠ Klasör oluşturma hatası: {e}")
            import traceback
            traceback.print_exc()
            sys.stdout.flush()
            print("   ⚠ Script devam ediyor...")
            sys.stdout.flush()
    
    # ========== Cookie ve Browser İşlemleri ==========
    
    def get_cookies_from_browser(self):
        """Playwright ile tarayıcı profilinden cookie'leri al - Giriş için görünür, indirme için headless"""
        import sys
        sys.stdout.flush()
        
        if not self.playwright:
            print("   🔄 Playwright başlatılıyor...")
            sys.stdout.flush()
            self.playwright = sync_playwright().start()
            print("   ✓ Playwright başlatıldı")
            sys.stdout.flush()
        
        p = self.playwright
        
        # Giriş yapma için görünür tarayıcı kullan
        login_context = None
        try:
            # Tarayıcı profilini kontrol et
            if os.path.exists(self.browser_context_path):
                # Profil var - mevcut cookie'leri kullan
                login_context = p.chromium.launch_persistent_context(
                    user_data_dir=self.browser_context_path,
                    headless=False  # Giriş için görünür
                )
                page = login_context.new_page()
                
                # Önce giriş sayfasına git
                try:
                    page.goto(f"{self.base_url}/Login/", wait_until="domcontentloaded", timeout=30000)
                    page.wait_for_timeout(1000)
                except Exception:
                    pass
                
                # Sonra arama sayfasına git
                try:
                    page.goto(f"{self.base_url}/ictihat/arama", wait_until="domcontentloaded", timeout=30000)
                    page.wait_for_timeout(1000)
                except Exception:
                    pass
                
                # Cookie'leri al
                cookies = login_context.cookies()
                has_login_cookie = False
                for cookie in cookies:
                    if cookie.get('name') == '.AspNet.ApplicationCookie':
                        has_login_cookie = True
                        break
                
                if not has_login_cookie:
                    print("⚠ Giriş yapılmamış!")
                    print("   📝 Lütfen tarayıcıda giriş yapın...")
                    print("   ⏳ Cookie kontrol ediliyor (otomatik devam edecek)...\n")
                    
                    # Periyodik cookie kontrolü (Enter beklemek yerine)
                    import time
                    max_wait_time = 300  # 5 dakika maksimum bekleme
                    check_interval = 2  # Her 2 saniyede bir kontrol et
                    start_time = time.time()
                    last_status_time = 0
                    
                    while True:
                        time.sleep(check_interval)
                        
                        # Cookie'leri tekrar kontrol et
                        cookies = login_context.cookies()
                        has_login_cookie = False
                        for cookie in cookies:
                            if cookie.get('name') == '.AspNet.ApplicationCookie':
                                has_login_cookie = True
                                break
                        
                        if has_login_cookie:
                            print("   ✓ Giriş yapıldı! Cookie bulundu.")
                            break
                        
                        # Timeout kontrolü
                        elapsed = time.time() - start_time
                        if elapsed > max_wait_time:
                            print("   ⚠ Zaman aşımı: 5 dakika içinde giriş yapılmadı.")
                            if login_context:
                                login_context.close()
                            return False
                        
                        # İlerleme göstergesi (her 10 saniyede bir)
                        if int(elapsed) - last_status_time >= 10:
                            print(f"   ⏳ Hala bekleniyor... ({int(elapsed)}s)")
                            last_status_time = int(elapsed)
            else:
                # İlk kez - kullanıcı manuel giriş yapacak
                print("🌐 İlk kez çalıştırılıyor...")
                print("   Tarayıcı açılacak, lütfen LEXPERA'ya giriş yapın.")
                print("   ⚠ ÖNEMLİ: Giriş yapana kadar tarayıcıyı kapatmayın!\n")
                
                login_context = p.chromium.launch_persistent_context(
                    user_data_dir=self.browser_context_path,
                    headless=False  # Giriş için görünür
                )
                page = login_context.new_page()
                
                try:
                    page.goto(f"{self.base_url}/Login/", wait_until="domcontentloaded", timeout=30000)
                    page.wait_for_timeout(1000)
                    print("   ⏳ Giriş sayfası açıldı.")
                    print("   📝 Lütfen giriş yapın...")
                except Exception as e:
                    print(f"   ⚠ Giriş sayfası yüklenirken hata: {e}")
                
                print("   ⏳ Cookie kontrol ediliyor (otomatik devam edecek)...\n")
                
                # Periyodik cookie kontrolü (Enter beklemek yerine)
                import time
                max_wait_time = 300  # 5 dakika maksimum bekleme
                check_interval = 2  # Her 2 saniyede bir kontrol et
                start_time = time.time()
                last_status_time = 0
                
                while True:
                    time.sleep(check_interval)
                    
                    # Cookie'leri kontrol et
                    cookies = login_context.cookies()
                    has_login_cookie = False
                    for cookie in cookies:
                        if cookie.get('name') == '.AspNet.ApplicationCookie':
                            has_login_cookie = True
                            break
                    
                    if has_login_cookie:
                        print("   ✓ Giriş yapıldı! Cookie bulundu.")
                        break
                    
                    # Timeout kontrolü
                    elapsed = time.time() - start_time
                    if elapsed > max_wait_time:
                        print("   ⚠ Zaman aşımı: 5 dakika içinde giriş yapılmadı.")
                        if login_context:
                            login_context.close()
                        return False
                    
                    # İlerleme göstergesi (her 10 saniyede bir)
                    if int(elapsed) - last_status_time >= 10:
                        print(f"   ⏳ Hala bekleniyor... ({int(elapsed)}s)")
                        last_status_time = int(elapsed)
            
            # Cookie'leri session'a ekle
            for cookie in cookies:
                if 'lexpera.com.tr' in cookie.get('domain', ''):
                    self.session.cookies.set(
                        cookie['name'],
                        cookie['value'],
                        domain=cookie.get('domain', '.lexpera.com.tr')
                    )
            
            # Cookie'leri normalize et (domain, path, secure, httpOnly bilgilerini düzelt)
            normalized_cookies = []
            for cookie in cookies:
                # Domain bilgisini düzelt
                domain = cookie.get('domain', '')
                if not domain or domain == '':
                    domain = '.lexpera.com.tr'
                elif not domain.startswith('.') and 'lexpera.com.tr' in domain:
                    domain = '.lexpera.com.tr'
                
                # Path bilgisini düzelt (yoksa /)
                path = cookie.get('path', '/')
                if not path:
                    path = '/'
                
                # Normalize edilmiş cookie oluştur
                normalized_cookie = {
                    'name': cookie.get('name', ''),
                    'value': cookie.get('value', ''),
                    'domain': domain,
                    'path': path,
                    'secure': cookie.get('secure', True),
                    'httpOnly': cookie.get('httpOnly', False),
                    'sameSite': cookie.get('sameSite', 'Lax')
                }
                
                # Expires bilgisi varsa ekle
                if 'expires' in cookie:
                    normalized_cookie['expires'] = cookie['expires']
                
                normalized_cookies.append(normalized_cookie)
            
            # Cookie'leri ve playwright instance'ını sakla (paralel context'ler için)
            self.cookies = normalized_cookies
            self.playwright_instance = p
            
            # Görünür tarayıcıyı kapat
            if login_context:
                login_context.close()
            
            # lexpera_scraper.py mantığı: İndirme işlemleri için persistent context kullan
            # Cookie'ler otomatik yüklenir, inject etmeye gerek yok
            print("   🚀 İndirme işlemleri için headless persistent context başlatılıyor...")
            self.context = p.chromium.launch_persistent_context(
                user_data_dir=self.browser_context_path,
                headless=True  # Headless modda çalış
            )
            
            # Cookie'lerin context'te mevcut olduğunu kontrol et (persistent context otomatik yükler)
            context_cookies = self.context.cookies()
            has_app_cookie = False
            app_cookie_value = None
            for cookie in context_cookies:
                if cookie.get('name') == '.AspNet.ApplicationCookie':
                    has_app_cookie = True
                    app_cookie_value = cookie.get('value', '')
                    print(f"   ✓ .AspNet.ApplicationCookie context'te mevcut (uzunluk: {len(app_cookie_value)})")
                    break
            
            if not has_app_cookie:
                print("   ⚠ UYARI: .AspNet.ApplicationCookie context'te bulunamadı!")
                print("   ⚠ Cookie'ler geçersiz olabilir veya süresi dolmuş olabilir")
            
            # Cookie'lerin doğru çalışıp çalışmadığını test et
            print("   🔍 Cookie'lerin doğruluğu test ediliyor...")
            test_page = self.context.new_page()
            try:
                # Test sayfasına git (arama sayfası - giriş gerektirir)
                test_page.goto(f"{self.base_url}/ictihat/arama", wait_until="domcontentloaded", timeout=30000)
                test_page.wait_for_timeout(2000)  # Sayfa yüklenmesi için bekle
                
                # Sayfa içeriğini kontrol et
                test_content = test_page.content()
                test_soup = BeautifulSoup(test_content, 'html.parser')
                page_text = test_soup.get_text().lower()
                
                # "Hesabınız Aktif Değil" mesajı var mı kontrol et
                error_keywords = [
                    "hesabınız aktif değil",
                    "lexpera - hesabınız aktif değil"
                ]
                
                has_error = any(keyword in page_text for keyword in error_keywords)
                
                if has_error:
                    print("   ⚠ Cookie testi başarısız: 'Hesabınız Aktif Değil' mesajı tespit edildi")
                    print("   ⚠ Cookie'ler geçersiz olabilir veya süresi dolmuş olabilir")
                    print("   ⚠ UYARI: Context kapatılmıyor (paralel thread'ler kullanıyor olabilir)")
                    test_page.close()
                    # Context'i kapatma - paralel thread'ler kullanıyor olabilir
                    return False
                else:
                    print("   ✓ Cookie testi başarılı: Giriş yapılmış görünüyor")
            except Exception as e:
                print(f"   ⚠ Cookie testi sırasında hata: {e}")
                # Hata olsa bile devam et (test başarısız olabilir ama cookie'ler çalışıyor olabilir)
            finally:
                try:
                    test_page.close()
                except:
                    pass
            
            # Persistent context için browser ayrı bir obje değil, context'in kendisi browser'ı içerir
            self.browser = None  # Persistent context'te browser ayrı değil
            
            print("   ✓ Headless persistent context hazır!")
            return True
            
        except Exception as e:
            print(f"⚠ Cookie alma hatası: {e}")
            if login_context:
                try:
                    login_context.close()
                except:
                    pass
            return False
    
    def cleanup(self, close_browser=False):
        """Temizlik - Tüm bağlantıları kapat"""
        # DB bağlantılarını kapat (ÖNCE - en önemli)
        print("\n🔒 Veritabanı bağlantıları kapatılıyor...")
        for db_path_str, conn in list(self.db_connections.items()):
            try:
                # WAL checkpoint yap (WAL dosyalarını birleştir)
                try:
                    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
                    conn.commit()
                except:
                    pass
                
                # Bağlantıyı kapat
                conn.close()
                print(f"   ✓ Bağlantı kapatıldı: {db_path_str}")
            except Exception as e:
                print(f"   ⚠ Bağlantı kapatılamadı: {db_path_str} - {e}")
        self.db_connections.clear()
        self.db_locks.clear()
        
        # Browser ve context temizliği
        if self.context:
            try:
                for page in self.context.pages:
                    if not page.is_closed():
                        page.close()
                self.context.close()
            except:
                pass
        if self.browser and close_browser:
            try:
                self.browser.close()
            except:
                pass
        if self.playwright and close_browser:
            try:
                self.playwright.stop()
            except:
                pass
        
        print("   ✓ Temizlik tamamlandı")
    
    # ========== Arama İşlemleri ==========
    
    def search(self, query: str) -> Optional[Dict]:
        """Arama yap ve sonuç sayılarını al"""
        from urllib.parse import quote_plus
        
        encoded_query = quote_plus(query)
        url = f"{self.base_url}/Search/GetSearchTabsCounter/?_SearchQuery={encoded_query}"
        
        try:
            response = self.session.post(url, json={}, timeout=30)
            
            if response.status_code == 200:
                data = response.json()
                case_law_count = data.get('CaseLaw', {}).get('Hits', 0)
                print(f"  - İçtihat: {case_law_count:,}")
                return data
            else:
                print(f"✗ Arama hatası: {response.status_code}")
                return None
        except Exception as e:
            print(f"✗ Arama hatası: {e}")
            return None
    
    def get_search_results(self, query: str, page: int = 1) -> Optional[str]:
        """Arama sonuçlarını al"""
        import time
        
        included_courts = [
            "IITR.CaseLaw.YARGITAY_TR",
            "IITR.CaseLaw.DANISTAY_TR",
            "IITR.CaseLaw.BAM_TR",
            "IITR.CaseLaw.BIM_TR",
            "IITR.CaseLaw.ANAYASA_MAHKEMESI_TR",
        ]
        
        payload = {
            "ResultElementId": "#CaseLaw",
            "ClearFirst": 1 if page == 1 else 0,
            "_spvData": [{
                "ST": "CaseLaw",
                "SFL": [
                    {"N": "Page", "V": [page]},
                    {"N": "PageSize", "V": ["10"]},
                    {"N": "SearchQuery", "V": [query]},
                    {"N": "EnableHighlighter", "V": [True]},
                    {"N": "ClearFirst", "V": [1] if page == 1 else [0]},
                    {"N": "CaseLaw_Chamber", "V": included_courts},
                    {"N": "CaseLaw_CategoryChamber", "V": included_courts}
                ]
            }]
        }
        
        url = f"{self.base_url}/Search/SearchTabAppend/"
        headers = {
            'Content-Type': 'application/json',
            'X-Requested-With': 'XMLHttpRequest'
        }
        
        try:
            if page > 1:
                time.sleep(0.5)
            
            response = self.session.post(url, json=payload, headers=headers, timeout=30)
            
            if response.status_code == 200:
                return response.text
            else:
                print(f"✗ Sonuç alma hatası: {response.status_code}")
                return None
        except Exception as e:
            print(f"✗ Sonuç alma hatası: {e}")
            return None
    
    def parse_results(self, html_content: str) -> List[Dict]:
        """Arama sonuçlarını parse et"""
        results = []
        try:
            soup = BeautifulSoup(html_content, 'html.parser')
            items = soup.find_all('div', class_=lambda x: x and 'document-item' in str(x))
            if not items:
                items = soup.find_all('div', class_=lambda x: x and 'result' in str(x).lower())
            
            for item in items:
                try:
                    title_tag = item.find('a') or item.find('h3') or item.find('h2')
                    if title_tag:
                        title = title_tag.get_text(strip=True)
                        url = title_tag.get('href', '')
                        if url and not url.startswith('http'):
                            url = f"{self.base_url}{url}"
                        
                        abstract_tag = item.find('p') or item.find('div', class_=lambda x: x and 'abstract' in str(x).lower())
                        abstract = abstract_tag.get_text(strip=True) if abstract_tag else ""
                        
                        results.append({
                            'title': title,
                            'url': url,
                            'abstract': abstract
                        })
                except:
                    continue
        except Exception as e:
            print(f"Parse hatası: {e}")
        
        return results
    
    # ========== Karar İndirme ==========
    
    def get_decision_detail(self, url: str, context=None, browser=None, retry_count=0) -> Optional[Dict]:
        """Karar detayını al - context parametresi ile paralel indirme desteği"""
        import time
        start_time = time.time()  # Performans ölçümü için
        
        # Context parametresi verilmişse onu kullan (paralel indirme için)
        # Yoksa self.context kullan (sıralı indirme için)
        use_context = context if context else self.context
        use_browser = browser  # Cleanup için sakla
        
        try:
            if not use_context:
                return None
            
            # Context'in hala açık olduğunu kontrol et - try-except ile güvenli kontrol
            try:
                # Context'in yeni bir sayfa oluşturmayı dene (context açıksa çalışır)
                page = use_context.new_page()
            except Exception as context_error:
                # Context kapatılmış veya geçersiz, None döndür
                with self.print_lock:
                    print(f"  ⚠ Context kapatılmış veya geçersiz, karar indirilemedi: {url[:80]}...")
                    print(f"  ⚠ Hata: {context_error}")
                return None
            
            try:
                # Hızlandırma: networkidle yerine domcontentloaded kullan
                page.goto(url, wait_until="domcontentloaded", timeout=20000)  # 30s → 20s
                page.wait_for_timeout(500)  # 1 saniye → 0.5 saniye
                
                html_content = page.content()
                page_soup = BeautifulSoup(html_content, 'html.parser')
                
                # Başlık
                title_text = ""
                title_tag = page_soup.find('h1')
                if title_tag:
                    title_text = title_tag.get_text(strip=True)
                else:
                    title_tag = page_soup.find('title')
                    if title_tag:
                        title_text = title_tag.get_text(strip=True)
                
                # Cookie kontrolü - "Hesabınız Aktif Değil" tespit edilirse cookie'leri yeniden çek
                error_keywords = [
                    "Hesabınız Aktif Değil",
                    "hesabınız aktif değil",
                    "LEXPERA - Hesabınız Aktif Değil"
                ]
                
                page_text = page_soup.get_text().lower()
                has_error = any(keyword.lower() in page_text for keyword in error_keywords)
                
                if has_error and retry_count < 2:  # Maksimum 2 retry
                    with self.print_lock:
                        print(f"  ⚠ 'Hesabınız Aktif Değil' tespit edildi (Deneme {retry_count + 1}/2)")
                        print(f"  ⚠ Persistent context kullanıldığı için cookie'ler otomatik yüklenir")
                        print(f"  ⚠ Cookie'lerin süresi dolmuş olabilir, lütfen tarayıcıda yeniden giriş yapın")
                    
                    # Sayfayı kapat
                    try:
                        page.close()
                    except:
                        pass
                    
                    # Persistent context kullandığımız için cookie inject yapmaya gerek yok
                    # Cookie'ler otomatik yüklenir. Eğer hata devam ederse, kullanıcının yeniden giriş yapması gerekir
                    # Retry - aynı URL'yi tekrar dene (belki geçici bir hata)
                    import time
                    time.sleep(1)  # Kısa bir bekleme
                    return self.get_decision_detail(url, context, browser, retry_count + 1)
                
                # Eski cookie re-fetch mantığı kaldırıldı (persistent context kullandığımız için gerekli değil)
                # Persistent context kullandığımız için cookie'ler otomatik yüklenir
                # Eğer "Hesabınız Aktif Değil" hatası devam ederse, kullanıcının yeniden giriş yapması gerekir
                
                # Metadata
                metadata = {}
                url_parts = url.split('/')
                if len(url_parts) >= 2:
                    doc_uri = url_parts[-1]
                    # URL'den bilgi çıkar: 11-hukuk-dairesi-e-2009-6624-k-2010-12837-t-13-12-2010
                    parts = doc_uri.split('-')
                    if len(parts) >= 5:
                        try:
                            case_info = f"E. {parts[3]}/{parts[4]} K. {parts[5]}/{parts[6]}"
                            date_info = f"T. {parts[7]}.{parts[8]}.{parts[9]}"
                            metadata['case_info'] = case_info
                            metadata['date_info'] = date_info
                        except:
                            pass
                
                # İçerik - DocumentUISegmentAll endpoint'ini dinle
                ajax_content = None
                document_responses = []
                
                def handle_response(response):
                    if 'DocumentUISegmentAll' in response.url:
                        try:
                            if response.status == 200:
                                document_responses.append(response)
                        except:
                            pass
                
                page.on("response", handle_response)
                
                # Hızlandırma: Sayfayı reload etmeden önce kısa bir süre bekle (AJAX çağrısı için)
                # Eğer response listener zaten yakaladıysa reload'a gerek yok
                page.wait_for_timeout(1000)  # 2 saniye → 1 saniye (AJAX çağrısı için)
                
                # Eğer response henüz gelmediyse, reload yap (ama daha hızlı)
                if not document_responses:
                    page.reload(wait_until="domcontentloaded", timeout=20000)  # 30s → 20s
                    page.wait_for_timeout(500)  # 1 saniye → 0.5 saniye
                
                # AJAX içeriğini al
                for response in document_responses:
                    try:
                        content_text = response.text()
                        if content_text and len(content_text) > 100:
                            ajax_content = content_text
                            break
                    except:
                        continue
                
                # İçeriği parse et - lexpera_scraper.py mantığı
                content = ""
                
                # AJAX içeriği varsa onu kullan (daha temiz ve tam içerik)
                if ajax_content:
                    try:
                        # Önce JSON olup olmadığını kontrol et
                        try:
                            ajax_json = json.loads(ajax_content)
                            # JSON içinde Content veya html alanı var mı?
                            if isinstance(ajax_json, list) and len(ajax_json) > 0:
                                # Liste formatında: [{"ElementId": "...", "Content": "..."}]
                                for item in ajax_json:
                                    if isinstance(item, dict) and 'Content' in item:
                                        ajax_content = item['Content']
                                        break
                                    elif isinstance(item, dict) and 'html' in item:
                                        ajax_content = item['html']
                                        break
                            elif isinstance(ajax_json, dict):
                                # Dict formatında: {"Content": "..."} veya {"html": "..."}
                                if 'Content' in ajax_json:
                                    ajax_content = ajax_json['Content']
                                elif 'html' in ajax_json:
                                    ajax_content = ajax_json['html']
                        except (json.JSONDecodeError, ValueError):
                            # JSON değil, HTML veya düz metin
                            pass
                        
                        # AJAX içeriği HTML formatında - document-content-wrapper içindeki içeriği al
                        ajax_soup = BeautifulSoup(ajax_content, 'html.parser')
                        
                        # document-content-wrapper div'ini bul
                        content_wrapper = ajax_soup.find('div', class_='document-content-wrapper')
                        if content_wrapper:
                            # Tüm paragrafları al (grounds-paragraph ve verdict-paragraph)
                            paragraphs = content_wrapper.find_all(['p'], class_=lambda x: x and ('grounds-paragraph' in str(x) or 'verdict-paragraph' in str(x)))
                            if paragraphs:
                                # Paragrafları birleştir
                                content = '\n'.join([p.get_text(strip=True) for p in paragraphs if p.get_text(strip=True)])
                            else:
                                # Paragraf yoksa tüm metni al
                                content = content_wrapper.get_text(separator='\n', strip=True)
                        else:
                            # document-content-wrapper yoksa tüm HTML'i parse et
                            content = ajax_soup.get_text(separator='\n', strip=True)
                    except Exception as e:
                        # AJAX içeriği düz metin olabilir
                        content = ajax_content.strip()
                
                # AJAX içeriği yoksa sayfa içeriğinden parse et
                if not content and page_soup:
                    # Ana sayfa içeriğinden karar metnini parse et
                    content_divs = page_soup.find_all(['div', 'article', 'section'], class_=lambda x: x and any(
                        keyword in str(x).lower() for keyword in ['content', 'body', 'text', 'decision', 'karar', 'ictihat']
                    ))
                    
                    if content_divs:
                        # En büyük içerik div'ini bul
                        content_div = max(content_divs, key=lambda x: len(x.text))
                        content = content_div.get_text(separator='\n', strip=True)
                    else:
                        # Alternatif: main, article veya body içeriği
                        main = page_soup.find('main') or page_soup.find('article') or page_soup.find('body')
                        if main:
                            # Script ve style tag'lerini kaldır
                            for script in main(['script', 'style', 'nav', 'header', 'footer']):
                                script.decompose()
                            content = main.get_text(separator='\n', strip=True)
                
                # İçeriği temizle ve doğrula
                if content:
                    # "Hesabınız Aktif Değil" gibi hata mesajlarını filtrele
                    error_keywords = [
                        "Hesabınız Aktif Değil",
                        "hesabınız aktif değil",
                        "LEXPERA - Hesabınız Aktif Değil",
                        "Çerezler",
                        "cookies",
                        "cookie",
                        "Web sitemizde çerezler"
                    ]
                    
                    content_lower = content.lower()
                    for keyword in error_keywords:
                        if keyword.lower() in content_lower:
                            # Hata mesajı içeriyor, içeriği temizle
                            content = ""
                            break
                    
                    # İçerik çok kısa ise (100 karakterden az) geçersiz say
                    if len(content.strip()) < 100:
                        content = ""
                
                # Eğer hala içerik yoksa, placeholder
                if not content:
                    content = "İçerik alınamadı"
                
                # Başlık kontrolü - "Hesabınız Aktif Değil" gibi hata mesajlarını filtrele
                if title_text:
                    error_keywords = [
                        "Hesabınız Aktif Değil",
                        "hesabınız aktif değil",
                        "LEXPERA - Hesabınız Aktif Değil"
                    ]
                    
                    title_lower = title_text.lower()
                    for keyword in error_keywords:
                        if keyword.lower() in title_lower:
                            # Başlık hata mesajı içeriyor, URL'den başlık oluştur
                            url_parts = url.split('/')
                            if len(url_parts) >= 2:
                                doc_uri = url_parts[-1]
                                # URL'den başlık oluştur: 11-hukuk-dairesi-e-2009-6624-k-2010-12837-t-13-12-2010
                                parts = doc_uri.split('-')
                                if len(parts) >= 5:
                                    try:
                                        title_text = f"{parts[0]}. HD., E. {parts[3]}/{parts[4]} K. {parts[5]}/{parts[6]} T. {parts[7]}.{parts[8]}.{parts[9]}"
                                    except:
                                        title_text = doc_uri
                            break
                
                # Mevzuat bilgisi alınmıyor (performans için devre dışı)
                legislation = None
                
                # Sayfayı kapat
                try:
                    page.close()
                except:
                    pass
                
                # URL'den base URL'i çıkar
                base_url = "https://www.lexpera.com.tr/"
                if url.startswith(base_url):
                    url_short = url[len(base_url):]
                else:
                    url_short = url
                
                result = {
                    'title': title_text,
                    'url': url_short,  # JSON'da kısa URL
                    'url_full': url,   # Dosya adı oluşturmak için tam URL (geçici)
                    'content': content,
                    'metadata': metadata,
                    'legislation': legislation if legislation else []
                }
                
                # Performans ölçümü
                elapsed_time = time.time() - start_time
                print(f"  ⏱️  Karar indirme süresi: {elapsed_time:.2f} saniye")
                
                return result
                
            except Exception as e:
                try:
                    page.close()
                except:
                    pass
                raise e
                
        except Exception as e:
            print(f"  ✗ Karar detayı hatası: {e}")
            import traceback
            traceback.print_exc()
            return None
    
    def create_context_for_thread(self):
        """Paralel indirme için thread-safe context oluştur - Normal context + cookie inject"""
        if not self.cookies:
            with self.print_lock:
                print(f"  ⚠ UYARI: Cookie'ler mevcut değil, thread context oluşturulamıyor!")
            return None
        
        try:
            # Asyncio event loop çakışmasını önlemek için event loop'u devre dışı bırak
            import asyncio
            try:
                # Mevcut event loop'u kaldır (ThreadPoolExecutor ile çakışmayı önlemek için)
                loop = asyncio.get_event_loop()
                if loop.is_running():
                    # Event loop çalışıyorsa, yeni bir event loop policy kullan
                    asyncio.set_event_loop(None)
            except:
                # Event loop yoksa veya hata varsa, yeni bir tane oluştur
                try:
                    asyncio.set_event_loop(asyncio.new_event_loop())
                except:
                    pass
            
            # Her thread için YENİ Playwright instance başlat (thread-safe için)
            from playwright.sync_api import sync_playwright
            playwright = sync_playwright().start()
            
            # Normal context oluştur (persistent değil, thread-safe)
            browser = playwright.chromium.launch(headless=True)
            context = browser.new_context()
            
            # Cookie'leri context'e ekle
            if self.cookies:
                # Önce bir sayfa aç ve sayfaya git (cookie eklemek için domain'e ihtiyaç var)
                temp_page = context.new_page()
                try:
                    # Önce sayfaya git (cookie eklemek için domain'e ihtiyaç var)
                    temp_page.goto(f"{self.base_url}/ictihat/arama", wait_until="domcontentloaded", timeout=30000)
                    temp_page.wait_for_timeout(1000)  # Sayfa yüklenmesi için bekle
                except Exception as e:
                    # Sayfa yüklenemese bile devam et
                    with self.print_lock:
                        print(f"  ⚠ Thread context sayfa yükleme hatası: {e}")
                
                # Cookie'leri sayfaya gittikten SONRA ekle
                try:
                    context.add_cookies(self.cookies)
                    with self.print_lock:
                        print(f"  ✓ Thread context'e {len(self.cookies)} cookie eklendi")
                except Exception as e:
                    # Eğer direkt ekleme başarısız olursa, cookie formatını kontrol et
                    with self.print_lock:
                        print(f"  ⚠ Cookie ekleme hatası: {e}")
                    # Cookie'leri tek tek eklemeyi dene
                    success_count = 0
                    for cookie in self.cookies:
                        try:
                            context.add_cookies([cookie])
                            success_count += 1
                        except Exception as cookie_error:
                            # Tek cookie eklenemezse atla
                            with self.print_lock:
                                print(f"  ⚠ Cookie eklenemedi ({cookie.get('name', 'unknown')}): {cookie_error}")
                            pass
                    with self.print_lock:
                        print(f"  ✓ {success_count}/{len(self.cookies)} cookie başarıyla eklendi")
                
                # Cookie'lerin eklendiğini doğrula
                context_cookies = context.cookies()
                has_app_cookie = False
                app_cookie_value = None
                for cookie in context_cookies:
                    if cookie.get('name') == '.AspNet.ApplicationCookie':
                        has_app_cookie = True
                        app_cookie_value = cookie.get('value', '')
                        break
                
                if not has_app_cookie:
                    with self.print_lock:
                        print(f"  ⚠ UYARI: Thread context'ine .AspNet.ApplicationCookie eklenemedi!")
                        print(f"  ⚠ Mevcut cookie sayısı: {len(context_cookies)}")
                else:
                    with self.print_lock:
                        print(f"  ✓ Thread context'te .AspNet.ApplicationCookie mevcut (uzunluk: {len(app_cookie_value)})")
                
                try:
                    temp_page.close()
                except:
                    pass
            
            # Cookie testi - Test sayfasına git ve "Hesabınız Aktif Değil" kontrolü yap
            try:
                test_page = context.new_page()
                test_page.goto(f"{self.base_url}/ictihat/arama", wait_until="domcontentloaded", timeout=30000)
                test_page.wait_for_timeout(2000)
                
                test_content = test_page.content()
                test_soup = BeautifulSoup(test_content, 'html.parser')
                page_text = test_soup.get_text().lower()
                
                error_keywords = ["hesabınız aktif değil", "lexpera - hesabınız aktif değil"]
                has_error = any(keyword in page_text for keyword in error_keywords)
                
                if has_error:
                    with self.print_lock:
                        print(f"  ⚠ UYARI: Thread context cookie testi başarısız - 'Hesabınız Aktif Değil' tespit edildi!")
                else:
                    with self.print_lock:
                        print(f"  ✓ Thread context cookie testi başarılı")
                
                test_page.close()
            except Exception as test_error:
                with self.print_lock:
                    print(f"  ⚠ Thread context cookie testi sırasında hata: {test_error}")
            
            # Playwright instance'ını da döndür (cleanup için)
            return context, browser, playwright
        except Exception as e:
            with self.print_lock:
                print(f"  ⚠ Context oluşturma hatası: {e}")
            import traceback
            traceback.print_exc()
            return None
    
    # ========== SQLite + FTS5 İşlemleri ==========
    
    def extract_court_info(self, url: str) -> tuple:
        """
        URL'den mahkeme türü ve mahkeme adını çıkar
        Returns: (court_type, court_name) veya (None, None)
        Örnek: ('yargitay', '20-hukuk-dairesi'), ('danistay', '5-daire')
        """
        if not url:
            return (None, None)
        
        # Base URL'i çıkar
        base_url = "https://www.lexpera.com.tr/"
        if url.startswith(base_url):
            relative_path = url[len(base_url):]
        else:
            relative_path = url
        
        # Path parçalarını al
        path_parts = relative_path.rstrip('/').split('/')
        if len(path_parts) < 2:
            return (None, None)
        
        # Son kısım dosya adı (örn: 20-hukuk-dairesi-e-2016-12015-k-2016-11480-t-29-11-2016)
        file_name = path_parts[-1]
        
        # Dizin yolu (örn: ictihat/yargitay)
        dir_path = '/'.join(path_parts[:-1])
        
        # Mahkeme türünü çıkar (dir_path'ten)
        court_type = None
        if 'yargitay' in dir_path:
            court_type = 'yargitay'
        elif 'danistay' in dir_path:
            court_type = 'danistay'
        elif 'bolge-adliye-mahkemesi' in dir_path or 'bam' in dir_path.lower():
            court_type = 'bolge-adliye-mahkemesi'
        elif 'bolge-idare-mahkemesi' in dir_path or 'bim' in dir_path.lower():
            court_type = 'bolge-idare-mahkemesi'
        elif 'anayasa-mahkemesi' in dir_path:
            court_type = 'anayasa-mahkemesi'
        
        # Mahkeme adını çıkar (file_name'den)
        court_name = None
        
        # Hukuk Genel Kurulu: hukuk-genel-kurulu-e-... veya hgk-e-...
        hgk_match = re.search(r'(hukuk-genel-kurulu|hgk)-e-(.+)$', file_name)
        if hgk_match:
            court_name = "hukuk-genel-kurulu"
        else:
            # Yargıtay: (\d+)-hukuk-dairesi-e- veya (\d+)-hd-e-
            yargitay_match = re.search(r'(\d+)-(hukuk-dairesi|hd)-e-(.+)$', file_name)
            if yargitay_match:
                daire_no = yargitay_match.group(1)
                mahkeme_type = yargitay_match.group(2)
                # Normalize: 8-hd -> 8-hukuk-dairesi
                if mahkeme_type == 'hd':
                    court_name = f"{daire_no}-hukuk-dairesi"
                else:
                    court_name = f"{daire_no}-{mahkeme_type}"
            else:
                # Danıştay: (\d+)-daire-e-...
                danistay_match = re.search(r'(\d+)-daire-e-(.+)$', file_name)
                if danistay_match:
                    daire_no = danistay_match.group(1)
                    court_name = f"{daire_no}-daire"
                else:
                    # BAM/BİM için: sehir-bam3-hd veya sehir-bim3-vdd formatı
                    # Örnek: kayseri-bam3-hd-e-2024-1472-k-2025-1770-t-5-11-2025
                    bam_bim_match = re.search(r'([a-z]+)-(bam|bim)(\d+)-([a-z]+)-e-(.+)$', file_name)
                    if bam_bim_match:
                        sehir = bam_bim_match.group(1)
                        mahkeme_tipi = bam_bim_match.group(2)  # bam veya bim
                        daire = bam_bim_match.group(3)
                        daire_tipi = bam_bim_match.group(4)  # hd, vdd, vb.
                        court_name = f"{sehir}-{mahkeme_tipi}{daire}-{daire_tipi}"
        
        return (court_type, court_name)
    
    def get_db_path(self, decision_data: Dict) -> Path:
        """Mahkeme türü + mahkeme bazlı sharding - Klasör yapısı ile DB dosya yolu belirle"""
        url = decision_data.get('url', '') or decision_data.get('url_full', '')
        
        # URL'den mahkeme bilgisini çıkar
        court_type, court_name = self.extract_court_info(url)
        
        # Fallback: Eğer mahkeme bilgisi çıkarılamazsa varsayılan kullan
        if not court_type or not court_name:
            # URL'den direkt çıkarmayı dene
            if 'yargitay' in url:
                court_type = 'yargitay'
            elif 'danistay' in url:
                court_type = 'danistay'
            else:
                court_type = 'unknown'
            court_name = 'unknown'
        
        # Özel karakterleri temizle (dosya/klasör adında kullanılamaz)
        court_type_clean = re.sub(r'[<>:"/\\|?*]', '_', court_type)
        court_name_clean = re.sub(r'[<>:"/\\|?*]', '_', court_name)
        
        # Klasör yapısı: sqlite/{court_type}/{court_name}/decisions.db
        # Örnek: sqlite/yargitay/20-hukuk-dairesi/decisions.db
        db_folder = Path(self.db_base_path) / court_type_clean / court_name_clean
        db_path = db_folder / "decisions.db"
        
        # Klasörü oluştur (yoksa)
        db_folder.mkdir(parents=True, exist_ok=True)
        
        return db_path
    
    def get_db_connection(self, db_path: Path):
        """DB bağlantısı al (cache'den veya yeni)"""
        db_path_str = str(db_path)
        
        if db_path_str not in self.db_connections:
            conn = sqlite3.connect(db_path_str, check_same_thread=False)
            conn.execute("PRAGMA journal_mode=WAL")  # WAL modu (paralel yazma için)
            conn.execute("PRAGMA synchronous=NORMAL")  # Performans için
            self._create_tables(conn)
            self.db_connections[db_path_str] = conn
            self.db_locks[db_path_str] = threading.Lock()
        
        return self.db_connections[db_path_str], self.db_locks[db_path_str]
    
    def _create_tables(self, conn):
        """Tablo ve FTS5 indeksleri oluştur"""
        cursor = conn.cursor()
        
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
        
        # FTS5 tablosu (Türkçe karakter desteği ile)
        cursor.execute("""
            CREATE VIRTUAL TABLE IF NOT EXISTS decisions_fts USING fts5(
                title,
                content,
                content=decisions,
                content_rowid=id,
                tokenize='unicode61'
            )
        """)
        
        # Trigger: Yeni kayıt eklendiğinde FTS5'e de ekle
        cursor.execute("""
            CREATE TRIGGER IF NOT EXISTS decisions_ai AFTER INSERT ON decisions BEGIN
                INSERT INTO decisions_fts(rowid, title, content) 
                VALUES (new.id, new.title, new.content);
            END
        """)
        
        # Trigger: Güncelleme
        cursor.execute("""
            CREATE TRIGGER IF NOT EXISTS decisions_au AFTER UPDATE ON decisions BEGIN
                UPDATE decisions_fts 
                SET title = new.title, content = new.content 
                WHERE rowid = new.id;
            END
        """)
        
        conn.commit()
    
    def check_url_in_db(self, url: str) -> bool:
        """URL'nin veritabanında olup olmadığını kontrol et"""
        if not url:
            return False
        
        # URL'yi temizle (base URL'i çıkar)
        base_url = "https://www.lexpera.com.tr/"
        if url.startswith(base_url):
            url = url[len(base_url):]
        
        # Tüm DB dosyalarını recursive olarak kontrol et (klasör yapısı için)
        db_files = list(Path(self.db_base_path).glob("**/decisions.db"))
        
        for db_path in db_files:
            try:
                conn = sqlite3.connect(str(db_path), check_same_thread=False)
                cursor = conn.cursor()
                cursor.execute("SELECT id FROM decisions WHERE url = ?", (url,))
                result = cursor.fetchone()
                conn.close()
                
                if result:
                    return True
            except:
                continue
        
        return False
    
    def get_decision_from_db(self, url: str) -> Optional[Dict]:
        """Veritabanından kararı oku"""
        if not url:
            return None
        
        try:
            # URL'yi temizle (base URL'i çıkar)
            base_url = "https://www.lexpera.com.tr/"
            if url.startswith(base_url):
                url = url[len(base_url):]
            
            # Tüm DB dosyalarını recursive olarak kontrol et (klasör yapısı için)
            db_files = list(Path(self.db_base_path).glob("**/decisions.db"))
            
            for db_path in db_files:
                try:
                    conn = sqlite3.connect(str(db_path), check_same_thread=False)
                    cursor = conn.cursor()
                    cursor.execute("SELECT title, url, content, metadata_json, legislation_json FROM decisions WHERE url = ?", (url,))
                    row = cursor.fetchone()
                    conn.close()
                    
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
    
    # def decision_to_html(self, decision_data: Dict, output_path: Path) -> Optional[Path]:
    #     """Kararı HTML'e çevir ve kaydet"""
    #     try:
    #         title = decision_data.get('title', 'Karar')
    #         url = decision_data.get('url', '#')
    #         content = decision_data.get('content', 'İçerik bulunamadı')
    #         metadata = decision_data.get('metadata', {})
    #         legislation = decision_data.get('legislation', [])
    #         
    #         html_content = f"""<!DOCTYPE html>
    # <html lang="tr">
    # <head>
    #     <meta charset="UTF-8">
    #     <meta name="viewport" content="width=device-width, initial-scale=1.0">
    #     <title>{title}</title>
    #     <style>
    #         * {{
    #             margin: 0;
    #             padding: 0;
    #             box-sizing: border-box;
    #         }}
    #         body {{
    #             font-family: 'Segoe UI', Tahoma, Geneva, Verdana, sans-serif;
    #             line-height: 1.6;
    #             background: linear-gradient(135deg, #667eea 0%, #764ba2 100%);
    #             min-height: 100vh;
    #             padding: 20px;
    #         }}
    #         .container {{
    #             max-width: 1200px;
    #             margin: 0 auto;
    #             background-color: white;
    #             padding: 40px;
    #             border-radius: 12px;
    #             box-shadow: 0 10px 40px rgba(0,0,0,0.2);
    #         }}
    #         h1 {{
    #             color: #2c3e50;
    #             border-bottom: 4px solid #667eea;
    #             padding-bottom: 15px;
    #             margin-bottom: 30px;
    #             font-size: 28px;
    #         }}
    #         .metadata {{
    #             background: linear-gradient(135deg, #f5f7fa 0%, #c3cfe2 100%);
    #             padding: 20px;
    #             border-radius: 8px;
    #             margin-bottom: 30px;
    #             box-shadow: 0 2px 8px rgba(0,0,0,0.1);
    #         }}
    #         .metadata-item {{
    #             margin: 10px 0;
    #             display: flex;
    #             align-items: flex-start;
    #         }}
    #         .metadata-label {{
    #             font-weight: bold;
    #             color: #34495e;
    #             min-width: 120px;
    #             margin-right: 10px;
    #         }}
    #         .metadata-value {{
    #             color: #555;
    #             flex: 1;
    #         }}
    #         .url {{
    #             word-break: break-all;
    #             color: #667eea;
    #             text-decoration: none;
    #             transition: color 0.3s;
    #         }}
    #         .url:hover {{
    #             color: #764ba2;
    #             text-decoration: underline;
    #         }}
    #         .content {{
    #             white-space: pre-wrap;
    #             font-size: 15px;
    #             line-height: 2;
    #             color: #2c3e50;
    #             background-color: #fafbfc;
    #             padding: 30px;
    #             border-radius: 8px;
    #             border-left: 5px solid #667eea;
    #             box-shadow: 0 2px 8px rgba(0,0,0,0.05);
    #             font-family: 'Georgia', 'Times New Roman', serif;
    #         }}
    #         .info {{
    #             margin-top: 30px;
    #             padding: 15px;
    #             background-color: #e8f4f8;
    #             border-radius: 8px;
    #             font-size: 12px;
    #             color: #555;
    #             border-left: 4px solid #3498db;
    #         }}
    #     </style>
    # </head>
    # <body>
    #     <div class="container">
    #         <h1>{title}</h1>
    #         
    #         <div class="metadata">
    #             <div class="metadata-item">
    #                 <span class="metadata-label">URL:</span>
    #                 <span class="metadata-value">
    #                     <a href="{url}" target="_blank" class="url">{url}</a>
    #                 </span>
    #             </div>
    # """
    #         
    #         for key, value in metadata.items():
    #             label = key.replace('_', ' ').title()
    #             html_content += f"""
    #         <div class="metadata-item">
    #             <span class="metadata-label">{label}:</span>
    #             <span class="metadata-value">{value}</span>
    #         </div>
    # """
    #         
    #         html_content += f"""
    #     </div>
    #     
    #     <div class="content">{content}</div>
    #     
    #     <div class="info">
    #         <strong>📄 Kaynak:</strong> SQLite Veritabanı<br>
    #         <strong>💾 Format:</strong> SQLite → HTML (Test amaçlı)
    #     </div>
    # </div>
    # </body>
    # </html>
    # """
    #         
    #         # HTML dosyasını kaydet
    #         with open(output_path, 'w', encoding='utf-8') as f:
    #             f.write(html_content)
    #         
    #         return output_path
    #         
    #     except Exception as e:
    #         print(f"  ✗ HTML oluşturma hatası: {e}")
    #         import traceback
    #         traceback.print_exc()
    #         return None
    
    def save_to_sqlite(self, decision_data: Dict, url: str = None) -> bool:
        """Kararı SQLite'a kaydet (FTS5 ile) - Tek kayıt"""
        try:
            # İçerik kontrolü - geçersiz içerikleri kaydetme
            content = decision_data.get('content', '')
            if not content or content == "İçerik alınamadı" or len(content.strip()) < 100:
                with self.print_lock:
                    print(f"  ⚠ İçerik geçersiz, kaydedilmedi: {decision_data.get('url', '')[:80]}...")
                return False
            
            # Başlık kontrolü - "Hesabınız Aktif Değil" gibi hata mesajlarını filtrele
            title = decision_data.get('title', '')
            error_keywords = [
                "Hesabınız Aktif Değil",
                "hesabınız aktif değil",
                "LEXPERA - Hesabınız Aktif Değil"
            ]
            
            title_lower = title.lower()
            for keyword in error_keywords:
                if keyword.lower() in title_lower:
                    with self.print_lock:
                        print(f"  ⚠ Başlık hata mesajı içeriyor, kaydedilmedi: {decision_data.get('url', '')[:80]}...")
                    return False
            
            db_path = self.get_db_path(decision_data)
            conn, lock = self.get_db_connection(db_path)
            
            with lock:  # Thread-safe yazma
                cursor = conn.cursor()
                
                # URL'yi temizle (base URL'i çıkar) - standalone script mantığı
                check_url = url or decision_data.get('url', '')
                
                # Base URL'i çıkar: https://www.lexpera.com.tr/ -> kısa URL
                base_url = "https://www.lexpera.com.tr/"
                if check_url.startswith(base_url):
                    check_url = check_url[len(base_url):]
                
                # URL zaten varsa atla
                cursor.execute("SELECT id FROM decisions WHERE url = ?", (check_url,))
                if cursor.fetchone():
                    return True  # Zaten mevcut
                
                # Veriyi kaydet (trigger otomatik FTS5'e ekler)
                cursor.execute("""
                    INSERT INTO decisions (title, url, content, metadata_json, legislation_json)
                    VALUES (?, ?, ?, ?, ?)
                """, (
                    title,
                    check_url,  # Temizlenmiş URL (kısa format: ictihat/danistay/5-daire-e-...)
                    content,
                    json.dumps(decision_data.get('metadata', {})),
                    json.dumps(decision_data.get('legislation', []))
                ))
                
                conn.commit()
                return True
                
        except sqlite3.IntegrityError:
            # URL zaten mevcut
            return True
        except Exception as e:
            with self.print_lock:
                print(f"  ✗ SQLite kayıt hatası: {e}")
            return False
    
    def save_to_sqlite_batch(self, decisions_list: List[Dict]) -> int:
        """Kararları SQLite'a toplu kaydet (FTS5 ile) - Batch insert optimizasyonu"""
        if not decisions_list:
            return 0
        
        saved_count = 0
        # DB path'e göre grupla (aynı DB'ye giden kayıtları birlikte işle)
        decisions_by_db = {}
        
        for decision_data in decisions_list:
            try:
                db_path = self.get_db_path(decision_data)
                db_path_str = str(db_path)
                
                if db_path_str not in decisions_by_db:
                    decisions_by_db[db_path_str] = []
                decisions_by_db[db_path_str].append(decision_data)
            except:
                continue
        
        # Her DB için batch insert yap
        for db_path_str, db_decisions in decisions_by_db.items():
            try:
                db_path = Path(db_path_str)
                conn, lock = self.get_db_connection(db_path)
                
                with lock:  # Thread-safe yazma
                    cursor = conn.cursor()
                    
                    # Batch insert için hazırla
                    batch_data = []
                    for decision_data in db_decisions:
                        # URL'yi temizle
                        check_url = decision_data.get('url', '')
                        base_url = "https://www.lexpera.com.tr/"
                        if check_url.startswith(base_url):
                            check_url = check_url[len(base_url):]
                        
                        # URL zaten varsa atla (batch'te kontrol et)
                        cursor.execute("SELECT id FROM decisions WHERE url = ?", (check_url,))
                        if cursor.fetchone():
                            continue  # Zaten mevcut, atla
                        
                        batch_data.append((
                            decision_data.get('title', ''),
                            check_url,
                            decision_data.get('content', ''),
                            json.dumps(decision_data.get('metadata', {})),
                            json.dumps(decision_data.get('legislation', []))
                        ))
                    
                    # Batch insert (executemany daha hızlı)
                    if batch_data:
                        cursor.executemany("""
                            INSERT INTO decisions (title, url, content, metadata_json, legislation_json)
                            VALUES (?, ?, ?, ?, ?)
                        """, batch_data)
                        conn.commit()
                        saved_count += len(batch_data)
                        
            except Exception as e:
                with self.print_lock:
                    print(f"  ✗ SQLite batch kayıt hatası ({db_path_str}): {e}")
                continue
        
        return saved_count
    
    # ========== Checkpoint HTML Fonksiyonu ==========
    
    def save_checkpoint_html(self, checkpoint_data: Dict, checkpoint_file: str, case_law_count: int = 0):
        """Checkpoint verilerini HTML formatında kaydet"""
        try:
            html_file = checkpoint_file.replace('.json', '.html')
            
            last_page = checkpoint_data.get('last_page', 0)
            total_processed = checkpoint_data.get('total_processed', 0)
            total_saved = checkpoint_data.get('total_saved', 0)
            query = checkpoint_data.get('query', '')
            completed = checkpoint_data.get('completed', False)
            
            # İlerleme yüzdesi
            progress_percent = 0
            if case_law_count > 0:
                progress_percent = (total_saved / case_law_count * 100) if case_law_count > 0 else 0
            
            # Durum
            status = "✅ Tamamlandı" if completed else "🔄 Devam Ediyor"
            status_color = "#28a745" if completed else "#ffc107"
            
            html_content = f"""<!DOCTYPE html>
<html lang="tr">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>Checkpoint - {query}</title>
    <style>
        * {{
            margin: 0;
            padding: 0;
            box-sizing: border-box;
        }}
        body {{
            font-family: 'Segoe UI', Tahoma, Geneva, Verdana, sans-serif;
            background: linear-gradient(135deg, #667eea 0%, #764ba2 100%);
            min-height: 100vh;
            padding: 20px;
        }}
        .container {{
            max-width: 900px;
            margin: 0 auto;
            background-color: white;
            padding: 40px;
            border-radius: 12px;
            box-shadow: 0 10px 40px rgba(0,0,0,0.2);
        }}
        h1 {{
            color: #2c3e50;
            border-bottom: 4px solid #667eea;
            padding-bottom: 15px;
            margin-bottom: 30px;
            font-size: 28px;
        }}
        .status {{
            display: inline-block;
            padding: 8px 16px;
            border-radius: 6px;
            font-weight: bold;
            margin-bottom: 20px;
            background-color: {status_color};
            color: white;
        }}
        .info-grid {{
            display: grid;
            grid-template-columns: repeat(2, 1fr);
            gap: 20px;
            margin-bottom: 30px;
        }}
        .info-card {{
            background: linear-gradient(135deg, #f5f7fa 0%, #c3cfe2 100%);
            padding: 20px;
            border-radius: 8px;
            box-shadow: 0 2px 8px rgba(0,0,0,0.1);
        }}
        .info-label {{
            font-weight: bold;
            color: #34495e;
            margin-bottom: 8px;
            font-size: 14px;
        }}
        .info-value {{
            color: #2c3e50;
            font-size: 24px;
            font-weight: bold;
        }}
        .progress-bar {{
            width: 100%;
            height: 30px;
            background-color: #e0e0e0;
            border-radius: 15px;
            overflow: hidden;
            margin: 20px 0;
        }}
        .progress-fill {{
            height: 100%;
            background: linear-gradient(90deg, #667eea 0%, #764ba2 100%);
            display: flex;
            align-items: center;
            justify-content: center;
            color: white;
            font-weight: bold;
            transition: width 0.3s ease;
        }}
        .timestamp {{
            margin-top: 30px;
            padding: 15px;
            background-color: #e8f4f8;
            border-radius: 8px;
            font-size: 12px;
            color: #555;
            border-left: 4px solid #3498db;
            text-align: center;
        }}
    </style>
</head>
<body>
    <div class="container">
        <h1>📊 Checkpoint Raporu</h1>
        <div class="status">{status}</div>
        
        <div class="info-grid">
            <div class="info-card">
                <div class="info-label">🔍 Arama Kelimesi</div>
                <div class="info-value">{query}</div>
            </div>
            <div class="info-card">
                <div class="info-label">📄 Son İşlenen Sayfa</div>
                <div class="info-value">{last_page:,}</div>
            </div>
            <div class="info-card">
                <div class="info-label">📥 Toplam İşlenen</div>
                <div class="info-value">{total_processed:,}</div>
            </div>
            <div class="info-card">
                <div class="info-label">💾 Toplam Kaydedilen</div>
                <div class="info-value">{total_saved:,}</div>
            </div>
        </div>
        
        <div class="progress-bar">
            <div class="progress-fill" style="width: {min(progress_percent, 100):.1f}%">
                {progress_percent:.1f}%
            </div>
        </div>
        
        <div class="info-card" style="grid-column: 1 / -1;">
            <div class="info-label">📊 Toplam Sonuç</div>
            <div class="info-value">{case_law_count:,}</div>
        </div>
        
        <div class="timestamp">
            <strong>🕒 Son Güncelleme:</strong> {datetime.now().strftime('%d.%m.%Y %H:%M:%S')}<br>
            <strong>📁 Checkpoint Dosyası:</strong> {os.path.basename(checkpoint_file)}
        </div>
    </div>
</body>
</html>
"""
            
            with open(html_file, 'w', encoding='utf-8') as f:
                f.write(html_content)
            
            return html_file
            
        except Exception as e:
            print(f"  ⚠ Checkpoint HTML oluşturulamadı: {e}")
            return None
    
    # ========== Arama Fonksiyonu (FTS5 ile) ==========
    
    def search_in_db(self, search_term: str, limit: int = 100, court_type: Optional[str] = None, court_name: Optional[str] = None) -> List[Dict]:
        """Veritabanında FTS5 ile arama yap"""
        results = []
        # Recursive glob: tüm alt klasörlerdeki decisions.db dosyalarını bul
        db_files = list(Path(self.db_base_path).glob("**/decisions.db"))
        
        # Mahkeme filtresi (opsiyonel)
        if court_type:
            db_files = [f for f in db_files if f"/{court_type}/" in str(f) or f"\\{court_type}\\" in str(f)]
        if court_name:
            db_files = [f for f in db_files if f"/{court_name}/" in str(f) or f"\\{court_name}\\" in str(f)]
        
        for db_path in db_files:
            try:
                conn = sqlite3.connect(str(db_path), check_same_thread=False)
                conn.row_factory = sqlite3.Row
                cursor = conn.cursor()
                
                # FTS5 araması
                cursor.execute("""
                    SELECT 
                        d.id,
                        d.title,
                        d.url,
                        d.content,
                        d.metadata_json,
                        snippet(decisions_fts, 2, '<mark>', '</mark>', '...', 64) as snippet,
                        rank
                    FROM decisions d
                    JOIN decisions_fts fts ON d.id = fts.rowid
                    WHERE decisions_fts MATCH ?
                    ORDER BY rank
                    LIMIT ?
                """, (search_term, limit))
                
                for row in cursor.fetchall():
                    results.append({
                        'id': row['id'],
                        'title': row['title'],
                        'url': row['url'],
                        'content': row['content'],
                        'metadata': json.loads(row['metadata_json']) if row['metadata_json'] else {},
                        'snippet': row['snippet'],
                        'rank': row['rank'],
                        'db_source': db_path.name
                    })
                
                conn.close()
            except Exception as e:
                print(f"Arama hatası ({db_path}): {e}")
        
        # Rank'e göre sırala
        results.sort(key=lambda x: x.get('rank', 0))
        return results[:limit]


def main():
    import sys
    
    try:
        print("[DEBUG] main() fonksiyonu çağrıldı", flush=True)
        print("\n" + "=" * 50, flush=True)
        print("LEXPERA İçtihat Arama ve Görüntüleme - SQLite + FTS5", flush=True)
        print("=" * 50, flush=True)
        print("🚀 Script başlatılıyor...\n", flush=True)
        
        print("   🔄 Scraper oluşturuluyor...", flush=True)
        scraper = IctihatScraperSQLite()
        print("   ✓ Scraper oluşturuldu", flush=True)
        
        # Cookie'leri al - yeniden deneme mekanizması ile
        print("🍪 Cookie'ler alınıyor...")
        import sys
        sys.stdout.flush()  # Buffer'ı temizle
        max_retries = 10  # Maksimum 10 deneme
        retry_count = 0
        cookies_acquired = False
        
        while retry_count < max_retries and not cookies_acquired:
            try:
                if retry_count > 0:
                    print(f"\n🔄 Cookie alma tekrar deneniyor... (Deneme {retry_count + 1}/{max_retries})")
                    import time
                    time.sleep(2)  # Kısa bir bekleme
                
                print("   🔄 get_cookies_from_browser() çağrılıyor...")
                sys.stdout.flush()
                cookies_acquired = scraper.get_cookies_from_browser()
                print(f"   ✓ get_cookies_from_browser() tamamlandı, sonuç: {cookies_acquired}")
                sys.stdout.flush()
                
                if cookies_acquired:
                    print("\n✅ Cookie'ler başarıyla alındı!\n")
                    break
                else:
                    retry_count += 1
                    if retry_count < max_retries:
                        print(f"⚠ Cookie'ler alınamadı. {max_retries - retry_count} deneme hakkı kaldı.")
                        print("   Lütfen tarayıcıda giriş yapın ve tekrar deneyin...")
                    else:
                        print("✗ Cookie'ler alınamadı. Maksimum deneme sayısına ulaşıldı.")
                        print("   Lütfen tarayıcıda giriş yaptığınızdan emin olun ve scripti tekrar çalıştırın.")
                        scraper.cleanup(close_browser=True)
                        return
            except KeyboardInterrupt:
                print("\n\n⚠ Script kullanıcı tarafından durduruldu (cookie alma sırasında)!")
                scraper.cleanup(close_browser=True)
                raise  # KeyboardInterrupt'ı yukarı fırlat
        
        # Optimizasyon durumunu göster
        print("⚡ Hızlandırma Optimizasyonları:")
        print(f"   - Mevzuat bilgisi: {'Aktif' if scraper.fetch_legislation else 'Devre dışı (hızlandırma için)'}")
        print(f"   - Rate limiting: Kaldırıldı (hızlandırma için)")
        print()
        
        # Döngü - birden fazla arama yapabilmek için
        try:
            while True:
                print("\n" + "=" * 50)
                print("🔍 Yeni arama yapmak için kelime girin")
                print("   (Çıkmak için 'çık' veya 'exit' yazın)")
                print("   (Veritabanında arama için 'db:kelime' yazın)")
                print("-" * 50)
                
                # Arama kelimesi otomatik olarak "karar"
                query = "karar"
                print(f"\n🔍 Arama kelimesi: '{query}' (otomatik)")
                
                # Arama yap
                print(f"\n🔍 Arama başlatılıyor: '{query}'...")
                counters = scraper.search(query)
                
                if not counters:
                    print("✗ Arama başarısız!")
                    continue
                
                case_law_count = counters.get('CaseLaw', {}).get('Hits', 0)
                print(f"📊 İçtihat sonuç sayısı: {case_law_count:,}")
                
                # Checkpoint dosyası yolu (query'ye göre) - ictihat klasörüne kaydet
                checkpoint_file = os.path.join(scraper.db_base_path, f"checkpoint_{query}.json")
                
                # Checkpoint'i yükle (varsa)
                start_page = 1  # Checkpoint yoksa en baştan (sayfa 1) başla
                total_saved = 0
                total_processed = 0
                if os.path.exists(checkpoint_file):
                    try:
                        with open(checkpoint_file, 'r', encoding='utf-8') as f:
                            checkpoint = json.load(f)
                            start_page = checkpoint.get('last_page', 1) + 1  # Son işlenen sayfadan bir sonraki
                            total_saved = checkpoint.get('total_saved', 0)
                            total_processed = checkpoint.get('total_processed', 0)
                            print(f"\n📌 Checkpoint bulundu: Sayfa {start_page}'den devam ediliyor")
                            print(f"   - Önceki işlem: {total_processed} karar işlendi, {total_saved} karar kaydedildi")
                    except Exception as e:
                        print(f"  ⚠ Checkpoint yüklenirken hata: {e}, baştan başlanıyor")
                        start_page = 1
                
                # Limit yok - tüm kararlar indirilecek
                print(f"📥 Sonuçlar alınıyor...")
                page = start_page
                max_results = None  # Limit yok - tüm kararlar indirilecek
                batch_size = 10  # Her seferinde 10 sayfa işle
                
                # Paralel kaydetme için thread pool (tüm batch'ler için aynı)
                save_executor = ThreadPoolExecutor(max_workers=10)  # 10 paralel kaydetme
                
                # Paralel indirme için normal threading.Thread kullan (ThreadPoolExecutor asyncio ile çakışıyor)
                parallel_download_workers = 10  # Paralel indirme sayısı
                
                # Thread-local context'ler için storage
                thread_contexts = {}  # thread_id -> (context, browser, playwright)
                
                # 100 sayfada bir loglama için
                overall_start_time = None
                last_milestone_page = start_page - 1
                milestone_interval = 100  # Her 100 sayfada bir detaylı log
                
                # HTML oluşturma için sayaç (test amaçlı - ilk 20 karar için)
                # html_created_count = 0
                # html_created_lock = threading.Lock()  # Thread-safe sayaç için
                # max_html_files = 20  # İlk 20 karar için HTML oluştur
                
                while max_results is None or total_processed < max_results:
                    batch_start = page
                    batch_end = page + batch_size - 1
                    print(f"\n📄 Sayfa grubu: {batch_start}-{batch_end}")
                    
                    # Bu batch için sonuçları topla
                    batch_results_list = []
                    batch_results_count = 0
                    last_page_results = 0
                    
                    for i in range(batch_size):
                        if max_results is not None and total_processed >= max_results:
                            break
                            
                        html = scraper.get_search_results(query, page=page)
                        
                        if not html:
                            print(f"  ✗ Sayfa {page} alınamadı!")
                            break
                        
                        page_results = scraper.parse_results(html)
                        if not page_results:
                            print(f"  ✓ Sayfa {page}'de sonuç yok, durduruluyor.")
                            break
                        
                        batch_results_list.extend(page_results)
                        batch_results_count += len(page_results)
                        last_page_results = len(page_results)
                        print(f"  ✓ Sayfa {page}: {len(page_results)} sonuç bulundu")
                        
                        # Eğer sayfa sonuçları azsa, muhtemelen son sayfadayız
                        if len(page_results) < 10:  # Varsayılan sayfa başına sonuç sayısı
                            page += 1
                            break
                        
                        page += 1
                    
                    # 10 sayfalık grup tamamlandı
                    if batch_results_count > 0:
                        print(f"✓ Sayfa grubu {batch_start}-{page-1} tamamlandı: {batch_results_count} sonuç")
                    
                    # Bu batch'teki kararları indir ve kaydet
                    if batch_results_list:
                        import time as time_module
                        if overall_start_time is None:
                            overall_start_time = time_module.time()  # İlk batch başlangıç zamanı
                        batch_start_time = time_module.time()  # Batch başlangıç zamanı
                        print(f"\n📥 Sayfa grubu {batch_start}-{page-1} kararları indiriliyor (paralel: {parallel_download_workers} thread)...")
                        save_futures = []
                        batch_saved = 0
                        
                        # Queue-based paralel indirme (ThreadPoolExecutor yerine normal thread kullan)
                        download_queue = queue.Queue()
                        result_queue = queue.Queue()
                        
                        def download_worker(worker_id):
                            """Paralel indirme worker thread'i"""
                            import threading
                            thread_id = threading.current_thread().ident
                            
                            # Thread-local context oluştur (ilk kullanımda) - Retry mekanizması ile
                            if thread_id not in thread_contexts:
                                max_retries = 3
                                retry_count = 0
                                context_browser_playwright = None
                                
                                while retry_count < max_retries and not context_browser_playwright:
                                    if retry_count > 0:
                                        import time
                                        time.sleep(1)  # Retry arasında kısa bekleme
                                    
                                    context_browser_playwright = scraper.create_context_for_thread()
                                    
                                    if context_browser_playwright:
                                        thread_contexts[thread_id] = context_browser_playwright
                                        break
                                    else:
                                        retry_count += 1
                                        if retry_count < max_retries:
                                            with scraper.print_lock:
                                                print(f"  ⚠ Context oluşturma başarısız, tekrar deneniyor... ({retry_count}/{max_retries})")
                                
                                if not context_browser_playwright:
                                    with scraper.print_lock:
                                        print(f"  ✗ Context oluşturulamadı (max retry: {max_retries})")
                                    return
                            
                            context, browser, playwright = thread_contexts[thread_id]
                            
                            # Context'in hala geçerli olduğunu kontrol et
                            try:
                                _ = context.pages
                            except Exception as context_check_error:
                                with scraper.print_lock:
                                    print(f"  ⚠ Thread {worker_id}: Context geçersiz, worker sonlandırılıyor: {context_check_error}")
                                # Context geçersiz, thread'i sonlandır
                                return
                            
                            while True:
                                try:
                                    # Queue'dan iş al
                                    item = download_queue.get(timeout=1)
                                    if item is None:  # Poison pill - thread'i sonlandır
                                        break
                                    
                                    result_item, processed_count = item
                                    
                                    # Context'in hala geçerli olduğunu kontrol et (her işlem öncesi)
                                    try:
                                        _ = context.pages
                                    except Exception:
                                        with scraper.print_lock:
                                            print(f"  ⚠ Thread {worker_id}: Context kapatılmış, iş atlanıyor")
                                        result_queue.put(('ERROR', result_item, processed_count, 'Context kapatılmış'))
                                        continue
                                    
                                    # URL zaten varsa kontrol et - HTML oluşturulmuş mu?
                                    if scraper.check_url_in_db(result_item['url']):
                                        with scraper.print_lock:
                                            if max_results:
                                                print(f"  ⏭️  [{processed_count}/{max_results}] Zaten mevcut: {result_item['title'][:50]}...")
                                            else:
                                                print(f"  ⏭️  [{processed_count}] Zaten mevcut: {result_item['title'][:50]}...")
                                        
                                        # Zaten mevcut ama HTML oluşturulmamışsa, veritabanından okuyup HTML oluştur
                                        # HTML oluşturma devre dışı (yorum satırı)
                                        # with html_created_lock:
                                        #     current_count = html_created_count
                                        # 
                                        # if current_count < max_html_files:
                                        #     try:
                                        #         # Veritabanından kararı oku
                                        #         decision_from_db = scraper.get_decision_from_db(result_item['url'])
                                        #         if decision_from_db:
                                        #             with html_created_lock:
                                        #                 if html_created_count < max_html_files:
                                        #                     html_created_count += 1
                                        #                     current_count = html_created_count
                                        #                 else:
                                        #                     current_count = None
                                        #             
                                        #             if current_count:
                                        #                 with scraper.print_lock:
                                        #                     print(f"  🎨 [{current_count}/{max_html_files}] Mevcut karar için HTML oluşturuluyor...")
                                        #                 
                                        #                 # HTML dosya adı oluştur
                                        #                 url_part = decision_from_db.get('url', '').split('/')[-1] if '/' in decision_from_db.get('url', '') else 'decision'
                                        #                 url_part = re.sub(r'[<>:"/\\|?*]', '_', url_part)
                                        #                 html_filename = f"{url_part}.html"
                                        #                 html_path = Path(scraper.html_path) / html_filename
                                        #                 
                                        #                 html_file = scraper.decision_to_html(decision_from_db, html_path)
                                        #                 
                                        #                 if html_file:
                                        #                     with scraper.print_lock:
                                        #                         print(f"     ✓ [{current_count}/{max_html_files}] HTML oluşturuldu: {html_file.name}")
                                        #     except Exception as e:
                                        #         with scraper.print_lock:
                                        #             print(f"     ✗ HTML oluşturma hatası: {e}")
                                        
                                        # "Zaten mevcut" durumunu işaretlemek için özel tuple gönder
                                        result_queue.put(('SKIP', result_item, processed_count))
                                        download_queue.task_done()
                                        continue
                                    
                                    with scraper.print_lock:
                                        if max_results:
                                            print(f"  📥 [{processed_count}/{max_results}] İndiriliyor: {result_item['title'][:50]}...")
                                        else:
                                            print(f"  📥 [{processed_count}] İndiriliyor: {result_item['title'][:50]}...")
                                    
                                    # Context ile indir
                                    decision_detail = scraper.get_decision_detail(result_item['url'], context=context, browser=browser)
                                    result_queue.put((decision_detail, result_item, processed_count))
                                    download_queue.task_done()
                                except queue.Empty:
                                    continue
                                except KeyboardInterrupt:
                                    # KeyboardInterrupt'ı ana thread'e iletmek için queue'ya özel sinyal gönder
                                    result_queue.put(('INTERRUPT', None, None))
                                    break
                                except Exception as e:
                                    with scraper.print_lock:
                                        print(f"  ✗ İndirme hatası: {e}")
                                    result_queue.put((None, None, processed_count))
                                    download_queue.task_done()
                        
                        # Worker thread'leri başlat
                        download_threads = []
                        for i in range(parallel_download_workers):
                            t = threading.Thread(target=download_worker, args=(i,), daemon=True)
                            t.start()
                            download_threads.append(t)
                        
                        # Kararları queue'ya ekle
                        items_to_process = []
                        for idx, result in enumerate(batch_results_list, 1):
                            if max_results is not None and total_processed >= max_results:
                                break
                            
                            total_processed += 1
                            current_count = total_processed
                            items_to_process.append((result, current_count))
                            download_queue.put((result, current_count))
                        
                        # İndirme sonuçlarını bekle ve kaydet
                        completed = 0
                        total_items = len(items_to_process)
                        while completed < total_items:
                            try:
                                decision_detail, result_item, processed_count = result_queue.get(timeout=60)
                                
                                # KeyboardInterrupt kontrolü
                                if decision_detail == 'INTERRUPT':
                                    print("\n\n⚠ Script kullanıcı tarafından durduruldu (indirme sırasında)!")
                                    # Worker thread'leri sonlandır
                                    for _ in range(parallel_download_workers):
                                        download_queue.put(None)
                                    raise KeyboardInterrupt
                                
                                completed += 1
                                
                                # "Zaten mevcut" durumunu kontrol et
                                if decision_detail == 'SKIP':
                                    # Zaten mevcut, atlandı - başka bir şey yapma
                                    continue
                                
                                if decision_detail and result_item:
                                    # url_full'u result'tan çıkar (SQLite'da sadece kısa URL olsun)
                                    decision_detail_clean = decision_detail.copy()
                                    decision_detail_clean.pop('url_full', None)
                                    
                                    # İlk 20 karar için HTML oluştur (test amaçlı) - HEMEN, kaydetme beklemeden
                                    # HTML oluşturma devre dışı (yorum satırı)
                                    # with html_created_lock:
                                    #     current_count = html_created_count
                                    # 
                                    # if current_count < max_html_files:
                                    #     with html_created_lock:
                                    #         if html_created_count < max_html_files:
                                    #             html_created_count += 1
                                    #             current_count = html_created_count
                                    #         else:
                                    #             current_count = None
                                    #     
                                    #     if current_count:
                                    #         try:
                                    #             with scraper.print_lock:
                                    #                 print(f"\n🎨 [{current_count}/{max_html_files}] KARAR HTML'E ÇEVRİLİYOR...")
                                    #             
                                    #             # HTML dosya adı oluştur
                                    #             url_part = decision_detail_clean.get('url', '').split('/')[-1] if '/' in decision_detail_clean.get('url', '') else 'decision'
                                    #             # URL'deki özel karakterleri temizle
                                    #             url_part = re.sub(r'[<>:"/\\|?*]', '_', url_part)
                                    #             html_filename = f"{url_part}.html"
                                    #             html_path = Path(scraper.html_path) / html_filename
                                    #             
                                    #             html_file = scraper.decision_to_html(decision_detail_clean, html_path)
                                    #             
                                    #             if html_file:
                                    #                 with scraper.print_lock:
                                    #                     print(f"   ✓ [{current_count}/{max_html_files}] HTML oluşturuldu: {html_file.name}")
                                    #                     print(f"   📍 Yol: {html_file.absolute()}")
                                    #             else:
                                    #                 with scraper.print_lock:
                                    #                     print(f"   ⚠ [{current_count}/{max_html_files}] HTML dosyası oluşturulamadı!")
                                    #         except Exception as e:
                                    #             with scraper.print_lock:
                                    #                 print(f"   ✗ [{current_count}/{max_html_files}] HTML oluşturma hatası: {e}")
                                    #             import traceback
                                    #             traceback.print_exc()
                                    
                                    # Paralel kaydetme - thread pool'a gönder
                                    save_future = save_executor.submit(
                                        scraper.save_to_sqlite, 
                                        decision_detail_clean, 
                                        result_item['url']
                                    )
                                    save_futures.append(save_future)
                                    batch_saved += 1
                                    total_saved += 1
                                    with scraper.print_lock:
                                        print(f"  ✓ İndirildi ve kaydetme kuyruğa eklendi")
                                else:
                                    with scraper.print_lock:
                                        print(f"  ✗ İndirilemedi")
                            except queue.Empty:
                                break
                        
                        # Worker thread'leri sonlandır
                        for _ in range(parallel_download_workers):
                            download_queue.put(None)  # Poison pill
                        
                        # Thread'lerin bitmesini bekle
                        for t in download_threads:
                            t.join(timeout=5)
                        
                        # Context'leri temizleme - PERFORMANS İÇİN YENİDEN KULLANIM
                        # Not: Context'ler bir sonraki batch'te kullanılabilir, bellek sorunu olmadığı sürece kapatmıyoruz
                        # Eğer bellek sorunu yaşanırsa, aşağıdaki kodun yorumunu kaldırın
                        # for thread_id, (context, browser, playwright) in thread_contexts.items():
                        #     try:
                        #         context.close()
                        #         browser.close()
                        #         playwright.stop()
                        #     except:
                        #         pass
                        # thread_contexts.clear()
                        
                        # Performans optimizasyonu: Context'leri batch'ler arası yeniden kullanıyoruz
                        # Bu sayede her batch'te yeni Playwright instance oluşturulmuyor
                        
                        # Bu batch'in kaydetme işlemlerinin bitmesini bekle
                        if save_futures:
                            print(f"\n⏳ Sayfa grubu {batch_start}-{page-1}: {len(save_futures)} dosya kaydediliyor...")
                            # Tüm kaydetme işlemlerinin bitmesini bekle
                            for save_future in save_futures:
                                try:
                                    save_future.result()  # İşlemin bitmesini bekle
                                except Exception as e:
                                    with scraper.print_lock:
                                        print(f"  ✗ Kaydetme hatası: {e}")
                            
                            # Performans metrikleri
                            batch_end_time = time_module.time()
                            batch_duration = batch_end_time - batch_start_time
                            avg_time_per_decision = batch_duration / batch_saved if batch_saved > 0 else 0
                            decisions_per_minute = (batch_saved / batch_duration * 60) if batch_duration > 0 else 0
                            
                            print(f"✓ Sayfa grubu {batch_start}-{page-1} tamamlandı: {batch_saved} karar kaydedildi (Toplam: {total_saved})")
                            print(f"  ⏱️  Performans: {batch_duration:.1f}s toplam, {avg_time_per_decision:.2f}s/karar, {decisions_per_minute:.1f} karar/dakika ({parallel_download_workers} thread)")
                            print()  # Boş satır ekle
                            
                            # 100 sayfada bir detaylı loglama
                            current_page = page - 1
                            if current_page - last_milestone_page >= milestone_interval:
                                last_milestone_page = current_page
                                overall_duration = time_module.time() - overall_start_time
                                overall_avg_time_per_decision = overall_duration / total_saved if total_saved > 0 else 0
                                overall_decisions_per_minute = (total_saved / overall_duration * 60) if overall_duration > 0 else 0
                                
                                # Kalan tahmini süre (eğer toplam sonuç sayısı biliniyorsa)
                                if case_law_count > 0:
                                    remaining_decisions = case_law_count - total_saved
                                    if overall_decisions_per_minute > 0:
                                        estimated_minutes_remaining = remaining_decisions / overall_decisions_per_minute
                                        estimated_hours_remaining = estimated_minutes_remaining / 60
                                        if estimated_hours_remaining > 1:
                                            estimated_time_str = f"{estimated_hours_remaining:.1f} saat"
                                        else:
                                            estimated_time_str = f"{estimated_minutes_remaining:.0f} dakika"
                                    else:
                                        estimated_time_str = "hesaplanamıyor"
                                else:
                                    estimated_time_str = "bilinmiyor"
                                
                                print("\n" + "=" * 70)
                                print(f"📊 100 SAYFA ÖZET RAPORU (Sayfa {current_page})")
                                print("=" * 70)
                                print(f"  📄 İşlenen Sayfa: {current_page}")
                                print(f"  📥 Toplam İşlenen Karar: {total_processed:,}")
                                print(f"  💾 Toplam Kaydedilen Karar: {total_saved:,}")
                                print(f"  ⏱️  Toplam Geçen Süre: {overall_duration/60:.1f} dakika ({overall_duration/3600:.2f} saat)")
                                print(f"  📈 Ortalama Hız: {overall_decisions_per_minute:.1f} karar/dakika")
                                print(f"  ⚡ Ortalama Süre/Karar: {overall_avg_time_per_decision:.2f} saniye")
                                if case_law_count > 0:
                                    progress_percent = (total_saved / case_law_count * 100) if case_law_count > 0 else 0
                                    print(f"  📊 İlerleme: %{progress_percent:.1f} ({total_saved:,} / {case_law_count:,})")
                                    print(f"  ⏳ Tahmini Kalan Süre: {estimated_time_str}")
                                print("=" * 70)
                                print()
                            
                            # Checkpoint'i kaydet (sayfa grubu tamamlandıktan sonra)
                            try:
                                checkpoint_data = {
                                    'last_page': page - 1,  # Son işlenen sayfa
                                    'total_processed': total_processed,
                                    'total_saved': total_saved,
                                    'query': query
                                }
                                with open(checkpoint_file, 'w', encoding='utf-8') as f:
                                    json.dump(checkpoint_data, f, ensure_ascii=False, indent=2)
                                
                                # HTML checkpoint oluştur
                                html_file = scraper.save_checkpoint_html(checkpoint_data, checkpoint_file, case_law_count)
                                if html_file:
                                    print(f"  💾 Checkpoint kaydedildi: Sayfa {page - 1} (HTML: {os.path.basename(html_file)})")
                                else:
                                    print(f"  💾 Checkpoint kaydedildi: Sayfa {page - 1}")
                            except Exception as e:
                                print(f"  ⚠ Checkpoint kaydedilemedi: {e}")
                        
                        # Eğer son sayfaya ulaşıldıysa veya yeterli sonuç varsa çık
                        if last_page_results < 10 or (max_results is not None and total_processed >= max_results):
                            # Son checkpoint'i kaydet
                            try:
                                checkpoint_data = {
                                    'last_page': page - 1,
                                    'total_processed': total_processed,
                                    'total_saved': total_saved,
                                    'query': query,
                                    'completed': True
                                }
                                with open(checkpoint_file, 'w', encoding='utf-8') as f:
                                    json.dump(checkpoint_data, f, ensure_ascii=False, indent=2)
                                
                                # HTML checkpoint oluştur
                                scraper.save_checkpoint_html(checkpoint_data, checkpoint_file, case_law_count)
                            except:
                                pass
                            break
                    
                    # Thread pool'u kapat (download için thread kullanıyoruz, executor yok)
                    save_executor.shutdown(wait=True)
                    
                    if total_saved == 0:
                        print("\n✗ Hiç karar indirilemedi!")
                        break  # Döngüden çık
                    
                    print(f"\n✅ İşlem tamamlandı!")
                    print(f"📂 Toplam {total_saved} karar kaydedildi")
                    print(f"📂 Veritabanı: {scraper.db_base_path} klasöründe")
                    print(f"📌 Checkpoint dosyası korunuyor: {checkpoint_file}")
                    
                    # Temizlik yap
                    scraper.cleanup(close_browser=True)
                    
                    print("\n" + "-" * 50)
                    break  # İşlem tamamlandı, döngüden çık
        except KeyboardInterrupt:
            print("\n\n⚠ Script kullanıcı tarafından durduruldu (ana döngü)!")
            if 'scraper' in locals():
                scraper.cleanup(close_browser=True)
            raise  # KeyboardInterrupt'ı yukarı fırlat
        
    except KeyboardInterrupt:
        print("\n\n⚠ Script kullanıcı tarafından durduruldu!")
        if 'scraper' in locals():
            scraper.cleanup(close_browser=True)
    except Exception as e:
        print(f"\n\n✗ Beklenmeyen hata: {e}")
        import traceback
        traceback.print_exc()
        if 'scraper' in locals():
            scraper.cleanup(close_browser=True)


if __name__ == "__main__":
    import sys
    try:
        print("[DEBUG] Script başlatılıyor...", flush=True)
        main()
    except Exception as e:
        print(f"\n[ERROR] Script başlatılırken hata: {e}", flush=True)
        import traceback
        traceback.print_exc()
        input("\nÇıkmak için Enter'a basın...")

