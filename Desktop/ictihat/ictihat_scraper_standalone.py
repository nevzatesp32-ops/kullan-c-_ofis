"""
LEXPERA İçtihat Arama ve Görüntüleme Scripti
- İlk 2 kararı JSON olarak kaydeder (sadece metin)
- JSON'ı HTML'e çevirir
"""
from playwright.sync_api import sync_playwright
import requests
import json
from bs4 import BeautifulSoup
import os
from typing import List, Dict, Optional
from pathlib import Path
import threading
import queue
from concurrent.futures import ThreadPoolExecutor

class IctihatScraper:
    def __init__(self):
        self.base_url = "https://www.lexpera.com.tr"
        self.print_lock = threading.Lock()  # Thread-safe print için
        self.session = requests.Session()
        self.browser_context_path = "./browser_context"
        self.archive_path = r"P:\EVG_data"  # Kararların kaydedileceği dizin
        self.playwright = None
        self.context = None
        self.browser = None  # Browser instance (cleanup için)
        self.fetch_legislation = False  # Mevzuat bilgisini almak için flag (False = devre dışı, hızlandırma için)
        self.cookies = None  # Cookie'leri sakla (paralel context'ler için)
        self.playwright_instance = None  # Playwright instance'ını sakla (paralel context'ler için)
        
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
    
    def get_cookies_from_browser(self):
        """Playwright ile tarayıcı profilinden cookie'leri al - Giriş için görünür, indirme için headless"""
        if not self.playwright:
            self.playwright = sync_playwright().start()
        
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
                    print("   ⏸️  Giriş yaptıktan sonra buraya dönüp Enter'a basın...\n")
                    
                    try:
                        input("   [Giriş yaptıktan sonra Enter'a basın] ")
                    except (KeyboardInterrupt, EOFError):
                        print("\n   ⚠ İptal edildi.")
                        if login_context:
                            login_context.close()
                        return False
                    
                    print("   🔍 Giriş kontrol ediliyor...")
                    page.goto(f"{self.base_url}/Login/", wait_until="domcontentloaded", timeout=30000)
                    page.wait_for_timeout(1000)
                    
                    cookies = login_context.cookies()
                    has_login_cookie = False
                    for cookie in cookies:
                        if cookie.get('name') == '.AspNet.ApplicationCookie':
                            has_login_cookie = True
                            break
                    
                    if not has_login_cookie:
                        print("⚠ Hala giriş yapılmamış. Lütfen tekrar deneyin.")
                        if login_context:
                            login_context.close()
                        return False
                    
                    print("   ✓ Giriş yapıldı!")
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
                
                print("   ⏸️  Giriş yaptıktan sonra buraya dönüp Enter'a basın...\n")
                
                try:
                    input("   [Giriş yaptıktan sonra Enter'a basın] ")
                except (KeyboardInterrupt, EOFError):
                    print("\n   ⚠ İptal edildi.")
                    if login_context:
                        login_context.close()
                    return False
                
                print("   🔍 Giriş kontrol ediliyor...")
                try:
                    page.goto(f"{self.base_url}/Login/", wait_until="domcontentloaded", timeout=30000)
                    page.wait_for_timeout(1000)
                except Exception:
                    pass
                
                cookies = login_context.cookies()
                has_login_cookie = False
                for cookie in cookies:
                    if cookie.get('name') == '.AspNet.ApplicationCookie':
                        has_login_cookie = True
                        break
                
                if not has_login_cookie:
                    print("⚠ Giriş yapılmamış. Lütfen tekrar deneyin.")
                    if login_context:
                        login_context.close()
                    return False
                
                print("   ✓ Giriş yapıldı!")
            
            # Cookie'leri session'a ekle
            for cookie in cookies:
                if 'lexpera.com.tr' in cookie.get('domain', ''):
                    self.session.cookies.set(
                        cookie['name'],
                        cookie['value'],
                        domain=cookie.get('domain', '.lexpera.com.tr')
                    )
            
            # Cookie'leri ve playwright instance'ını sakla (paralel context'ler için)
            self.cookies = cookies
            self.playwright_instance = p
            
            # Görünür tarayıcıyı kapat
            if login_context:
                login_context.close()
            
            # İndirme işlemleri için headless context oluştur (normal browser context)
            # Persistent context kullanmıyoruz, böylece aynı user_data_dir sorunu olmaz
            print("   🚀 İndirme işlemleri için headless tarayıcı başlatılıyor...")
            browser = p.chromium.launch(headless=True)  # Normal browser launch
            self.context = browser.new_context()  # Normal context (persistent değil)
            
            # Cookie'leri headless context'e aktar
            if cookies:
                # Önce bir sayfa aç ve cookie'leri ekle
                temp_page = self.context.new_page()
                temp_page.goto(f"{self.base_url}/", wait_until="domcontentloaded", timeout=30000)
                self.context.add_cookies(cookies)
                temp_page.close()
            
            # Browser instance'ını sakla (cleanup için)
            self.browser = browser
            
            print("   ✓ Headless tarayıcı hazır!")
            return True
            
        except Exception as e:
            print(f"⚠ Cookie alma hatası: {e}")
            if login_context:
                try:
                    login_context.close()
                except:
                    pass
            return False
    
    def search(self, query: str) -> Optional[Dict]:
        """Arama yap ve sonuç sayılarını al"""
        from urllib.parse import quote_plus
        
        # Query'yi URL encode et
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
        """Arama sonuçlarını al - Doğru format ile API'ye istek gönder"""
        import time
        
        # Sadece belirli mahkemeleri dahil et (RTÜK hariç)
        included_courts = [
            "IITR.CaseLaw.YARGITAY_TR",
            "IITR.CaseLaw.DANISTAY_TR",
            "IITR.CaseLaw.BAM_TR",
            "IITR.CaseLaw.BIM_TR",
            "IITR.CaseLaw.ANAYASA_MAHKEMESI_TR",
        ]
        
        # Doğru payload formatını oluştur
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
            
            # Sonuç öğelerini bul
            items = soup.find_all('div', class_=lambda x: x and 'document-item' in str(x))
            if not items:
                items = soup.find_all('div', class_=lambda x: x and 'result' in str(x).lower())
            
            for item in items:
                try:
                    # Başlık ve link
                    link_tag = item.find('a', class_='document-link')
                    if not link_tag:
                        link_tag = item.find('a', href=True)
                    
                    if link_tag:
                        title = link_tag.get_text(strip=True)
                        url = link_tag.get('href', '')
                        if url and not url.startswith('http'):
                            url = f"{self.base_url}{url}"
                        
                        # Özet
                        abstract = ""
                        abstract_tag = item.find('p', class_='document-abstract')
                        if abstract_tag:
                            abstract = abstract_tag.get_text(strip=True)
                        
                        if title:
                            results.append({
                                'title': title,
                                'url': url,
                                'abstract': abstract,
                                'doc_uri': url.split('/')[-1] if '/' in url else 'unknown'
                            })
                except Exception:
                    continue
            
            return results
        except Exception as e:
            print(f"⚠ Parse hatası: {e}")
            return []
    
    def get_legislation_info(self, page, url: str, title: str, page_soup=None) -> Optional[List[Dict]]:
        """Mevzuat bilgisini LoadLinkSidebar endpoint'inden al"""
        try:
            import re
            import urllib.parse
            import time
            
            # URL'den karar türünü belirle (her zaman /ictihat/{karar-türü}/ formatında)
            category_address = "IITR.CaseLaw.YARGITAY_TR"  # Varsayılan
            url_match = re.search(r'/ictihat/([^/]+)/', url)
            if url_match:
                karar_turu = url_match.group(1)
                # Karar türüne göre CategoryAddress belirle
                karar_turu_mapping = {
                    'yargitay': 'IITR.CaseLaw.YARGITAY_TR',
                    'danistay': 'IITR.CaseLaw.DANISTAY_TR',
                    'bolge-adliye-mahkemesi': 'IITR.CaseLaw.BAM_TR',
                    'bolge-idare-mahkemesi': 'IITR.CaseLaw.BIM_TR',
                    'anayasa-mahkemesi': 'IITR.CaseLaw.ANAYASA_TR',
                    'reklam-kurulu': 'IITR.CaseLaw.REKLAM_TR',
                    'rekabet-kurulu': 'IITR.CaseLaw.REKABET_TR',
                    'kamu-ihale-kurulu': 'IITR.CaseLaw.DANISTAY_TR',  # KİK kararları Danıştay kategorisinde
                    # Diğer karar türleri için de eklenebilir
                }
                category_address = karar_turu_mapping.get(karar_turu, f"IITR.CaseLaw.{karar_turu.upper().replace('-', '_')}_TR")
            
            # SOPI'yi bul - ÖNCE URL'den oluşturmayı dene (daha hızlı)
            sopi = None
            
            # URL'den SOPI oluşturmayı dene (JavaScript parse etmeden - daha hızlı)
            if not sopi:
                # Yargıtay URL pattern: /ictihat/yargitay/11-hukuk-dairesi-e-2009-6624-k-2010-12837-t-13-12-2010
                # veya: ictihat/yargitay/11-hukuk-dairesi-e-2009-6624-k-2010-12837-t-13-12-2010
                url_match = re.search(r'(?:/ictihat)?/yargitay/(\d+)-hukuk-dairesi-e-(\d+)-(\d+)-k-(\d+)-(\d+)-t-(\d+)-(\d+)-(\d+)(?:/|$)', url)
                if url_match:
                    daire = url_match.group(1)
                    esas_yil = url_match.group(2)
                    esas_no = url_match.group(3)
                    karar_yil = url_match.group(4)
                    karar_no = url_match.group(5)
                    tarih_gun = url_match.group(6)
                    tarih_ay = url_match.group(7)
                    tarih_yil = url_match.group(8)
                    sopi = f"YA801D{tarih_yil}{tarih_ay.zfill(2)}{tarih_gun.zfill(2)}K{karar_yil}{karar_no}E{esas_yil}{esas_no}"
                    print(f"  ✓ Yargıtay SOPI URL'den oluşturuldu: {sopi}")
                else:
                    # Danıştay URL pattern: /ictihat/danistay/e-2015-2435-k-2015-3261-t-30-9-2015
                    # veya: ictihat/danistay/e-2015-2435-k-2015-3261-t-30-9-2015
                    danistay_match = re.search(r'(?:/ictihat)?/danistay/e-(\d+)-(\d+)-k-(\d+)-(\d+)-t-(\d+)-(\d+)-(\d+)(?:/|$)', url)
                    if danistay_match:
                        esas_yil = danistay_match.group(1)
                        esas_no = danistay_match.group(2)
                        karar_yil = danistay_match.group(3)
                        karar_no = danistay_match.group(4)
                        tarih_gun = danistay_match.group(5)
                        tarih_ay = danistay_match.group(6)
                        tarih_yil = danistay_match.group(7)
                        sopi = f"DA801D{tarih_yil}{tarih_ay.zfill(2)}{tarih_gun.zfill(2)}K{karar_yil}{karar_no}E{esas_yil}{esas_no}"
                        category_address = "IITR.CaseLaw.DANISTAY_TR"
                        print(f"  ✓ Danıştay SOPI URL'den oluşturuldu: {sopi}")
                    else:
                        # Bölge Adliye Mahkemesi (BAM) URL pattern: /ictihat/bolge-adliye-mahkemesi/kayseri-bam3-hd-e-2024-1472-k-2025-1770-t-5-11-2025
                        # veya: ictihat/bolge-adliye-mahkemesi/kayseri-bam3-hd-e-2024-1472-k-2025-1770-t-5-11-2025
                        bam_match = re.search(r'(?:/ictihat)?/bolge-adliye-mahkemesi/([a-z]+)-bam(\d+)-([a-z]+)-e-(\d+)-(\d+)-k-(\d+)-(\d+)-t-(\d+)-(\d+)-(\d+)(?:/|$)', url)
                        if bam_match:
                            sehir = bam_match.group(1)  # kayseri
                            daire = bam_match.group(2)  # 3
                            daire_tipi = bam_match.group(3)  # hd (hukuk dairesi)
                            esas_yil = bam_match.group(4)  # 2024
                            esas_no = bam_match.group(5)  # 1472
                            karar_yil = bam_match.group(6)  # 2025
                            karar_no = bam_match.group(7)  # 1770
                            tarih_gun = bam_match.group(8)  # 5
                            tarih_ay = bam_match.group(9)  # 11
                            tarih_yil = bam_match.group(10)  # 2025
                            
                            # Şehir kodunu oluştur (ilk 2 harf, büyük)
                            sehir_kod = sehir[:2].upper()  # KA (Kayseri)
                            # Daire tipi kodunu oluştur (hd -> HD, cd -> CD, vb.)
                            daire_tipi_kod = daire_tipi.upper()  # HD
                            
                            sopi = f"BA801C{sehir_kod}{daire}{daire_tipi_kod}D{tarih_yil}{tarih_ay.zfill(2)}{tarih_gun.zfill(2)}K{karar_yil}{karar_no}E{esas_yil}{esas_no}"
                            category_address = "IITR.CaseLaw.BAM_TR"
                            print(f"  ✓ BAM SOPI URL'den oluşturuldu: {sopi}")
                        else:
                            # Bölge İdare Mahkemesi (BİM) URL pattern: /ictihat/bolge-idare-mahkemesi/ankara-bim3-vdd-e-2023-1681-k-2025-364-t-6-3-2025
                            # veya: ictihat/bolge-idare-mahkemesi/ankara-bim3-vdd-e-2023-1681-k-2025-364-t-6-3-2025
                            bim_match = re.search(r'(?:/ictihat)?/bolge-idare-mahkemesi/([a-z]+)-bim(\d+)-([a-z]+)-e-(\d+)-(\d+)-k-(\d+)-(\d+)-t-(\d+)-(\d+)-(\d+)(?:/|$)', url)
                            if bim_match:
                                sehir = bim_match.group(1)  # ankara
                                daire = bim_match.group(2)  # 3
                                daire_tipi = bim_match.group(3)  # vdd (vergi dava dairesi)
                                esas_yil = bim_match.group(4)  # 2023
                                esas_no = bim_match.group(5)  # 1681
                                karar_yil = bim_match.group(6)  # 2025
                                karar_no = bim_match.group(7)  # 364
                                tarih_gun = bim_match.group(8)  # 6
                                tarih_ay = bim_match.group(9)  # 3
                                tarih_yil = bim_match.group(10)  # 2025
                                
                                # Şehir kodunu oluştur (ilk 2 harf, büyük)
                                sehir_kod = sehir[:2].upper()  # AN (Ankara)
                                # Daire tipi kodunu oluştur
                                daire_tipi_kod = daire_tipi.upper()  # VDD
                                
                                sopi = f"BI801C{sehir_kod}{daire}{daire_tipi_kod}D{tarih_yil}{tarih_ay.zfill(2)}{tarih_gun.zfill(2)}K{karar_yil}{karar_no}E{esas_yil}{esas_no}"
                                category_address = "IITR.CaseLaw.BIM_TR"
                                print(f"  ✓ BİM SOPI URL'den oluşturuldu: {sopi}")
                            else:
                                # Anayasa Mahkemesi URL pattern: /ictihat/anayasa-mahkemesi/e-2023-14121-t-3-7-2025
                                # veya: ictihat/anayasa-mahkemesi/e-2023-14121-t-3-7-2025
                                anayasa_match = re.search(r'(?:/ictihat)?/anayasa-mahkemesi/e-(\d+)-(\d+)-t-(\d+)-(\d+)-(\d+)(?:/|$)', url)
                                if anayasa_match:
                                    esas_yil = anayasa_match.group(1)  # 2023
                                    esas_no = anayasa_match.group(2)  # 14121
                                    tarih_gun = anayasa_match.group(3)  # 3
                                    tarih_ay = anayasa_match.group(4)  # 7
                                    tarih_yil = anayasa_match.group(5)  # 2025
                                    
                                    # Anayasa Mahkemesi için B (Bireysel Başvuru) kullanılır, karar numarası yok
                                    sopi = f"AN801D{tarih_yil}{tarih_ay.zfill(2)}{tarih_gun.zfill(2)}B{esas_yil}{esas_no}"
                                    category_address = "IITR.CaseLaw.ANAYASA_TR"
                                    print(f"  ✓ Anayasa Mahkemesi SOPI URL'den oluşturuldu: {sopi}")
                                else:
                                    # Reklam Kurulu URL pattern: /ictihat/reklam-kurulu/d-no-2022-3501-t-sayisi-331-t-tarihi-14-3-2023-1
                                    # veya: ictihat/reklam-kurulu/d-no-2022-3501-t-sayisi-331-t-tarihi-14-3-2023-1
                                    reklam_kurulu_match = re.search(r'(?:/ictihat)?/reklam-kurulu/d-no-(\d+)-(\d+)-t-sayisi-(\d+)-t-tarihi-(\d+)-(\d+)-(\d+)(?:-\d+)?(?:/|$)', url)
                                    if reklam_kurulu_match:
                                        d_yil = reklam_kurulu_match.group(1)  # 2022
                                        d_no = reklam_kurulu_match.group(2)  # 3501
                                        t_sayisi = reklam_kurulu_match.group(3)  # 331
                                        tarih_gun = reklam_kurulu_match.group(4)  # 14
                                        tarih_ay = reklam_kurulu_match.group(5)  # 3
                                        tarih_yil = reklam_kurulu_match.group(6)  # 2023
                                        
                                        # Reklam Kurulu için SOPI formatı: RE801D{YYYYMMDD}D{YYYY}{NO}T{SAYISI}
                                        # Örnek: RE801D20230314D20223501T331
                                        sopi = f"RE801D{tarih_yil}{tarih_ay.zfill(2)}{tarih_gun.zfill(2)}D{d_yil}{d_no}T{t_sayisi}"
                                        category_address = "IITR.CaseLaw.REKLAM_TR"
                                        print(f"  ✓ Reklam Kurulu SOPI URL'den oluşturuldu: {sopi}")
                                    else:
                                        # Kamu İhale Kurulu (KİK) URL pattern: /ictihat/kamu-ihale-kurulu/e-46906-k-2015-mk-213-t-21-05-2015
                                        # veya: ictihat/kamu-ihale-kurulu/e-46906-k-2015-mk-213-t-21-05-2015
                                        kik_match = re.search(r'(?:/ictihat)?/kamu-ihale-kurulu/e-(\d+)-k-(\d+)-mk-(\d+)-t-(\d+)-(\d+)-(\d+)(?:/|$)', url)
                                        if kik_match:
                                            esas_no = kik_match.group(1)  # 46906
                                            karar_yil = kik_match.group(2)  # 2015
                                            mk_no = kik_match.group(3)  # 213
                                            tarih_gun = kik_match.group(4)  # 21
                                            tarih_ay = kik_match.group(5)  # 05
                                            tarih_yil = kik_match.group(6)  # 2015
                                            
                                            # KİK kararları Danıştay kategorisinde, SOPI formatı DA801D ile başlar
                                            # Format: DA801D{YYYYMMDD}K{YYYY}{NO}E{YYYY}{NO}
                                            # KİK için özel format olabilir, şimdilik Danıştay formatını deneyelim
                                            sopi = f"DA801D{tarih_yil}{tarih_ay.zfill(2)}{tarih_gun.zfill(2)}K{karar_yil}{mk_no}E{tarih_yil}{esas_no}"
                                            category_address = "IITR.CaseLaw.DANISTAY_TR"
                                            print(f"  ✓ KİK SOPI URL'den oluşturuldu: {sopi}")
                                        else:
                                            # Rekabet Kurulu URL pattern: /ictihat/rekabet-kurulu/e-2008-1-147-k-10-72-1503-572-t-11-11-2010
                                            # veya: ictihat/rekabet-kurulu/e-2008-1-147-k-10-72-1503-572-t-11-11-2010
                                            rekabet_kurulu_match = re.search(r'(?:/ictihat)?/rekabet-kurulu/e-(\d+)-(\d+)-(\d+)-k-(\d+)-(\d+)-(\d+)-(\d+)-t-(\d+)-(\d+)-(\d+)(?:/|$)', url)
                                            if rekabet_kurulu_match:
                                                # Rekabet Kurulu için SOPI formatı karmaşık, JavaScript'ten bulmak daha iyi
                                                # Ama CategoryAddress'i belirleyebiliriz
                                                category_address = "IITR.CaseLaw.REKABET_TR"
                                                print(f"  ✓ Rekabet Kurulu pattern'i bulundu, SOPI JavaScript'ten bulunmalı")
                                            else:
                                                # Diğer karar türleri için
                                                # URL'den karar türü zaten çıkarıldı, CategoryAddress belirlendi
                                                # JavaScript'ten SOPI bulunmasını bekleyelim
                                                pass
            
            # Eğer URL'den SOPI oluşturulamadıysa, JavaScript'ten ara (fallback)
            if not sopi:
                if page_soup is None:
                    # Sayfa içeriğini al (sayfa hala açık olmalı)
                    # Not: Thread-safe olmayabilir, bu yüzden page_soup parametresi kullanılmalı
                    try:
                        if page:
                            html_content = page.content()
                            page_soup = BeautifulSoup(html_content, 'html.parser')
                        else:
                            print(f"  ⚠ SOPI bulunamadı (URL'den oluşturulamadı ve sayfa yok), mevzuat bilgisi alınamayacak")
                            return None
                    except Exception as e:
                        print(f"  ⚠ Sayfa içeriği alınamadı: {e}")
                        return None
                
                # Önce sayfa içeriğinden direkt SOPI ara (daha geniş arama)
                page_text = str(page_soup)
                # Farklı SOPI pattern'leri dene
                sopi_patterns = [
                    r'(?:var|let|const)\s+SOPI\s*=\s*["\']([^"\']+)["\']',  # var SOPI = "..."
                    r'SOPI\s*[:=]\s*["\']([^"\']+)["\']',  # SOPI: "..." veya SOPI = "..."
                    r'(?:YA|DA|BA|BI|AN|RK|RE)801[CD]\w{20,}',  # Direkt SOPI pattern (en az 20 karakter)
                    r'(?:YA|DA|BA|BI|AN|RK|RE)801[CD][A-Z0-9]{15,}',  # Daha spesifik pattern
                ]
                
                for pattern in sopi_patterns:
                    sopi_match = re.search(pattern, page_text)
                    if sopi_match:
                        if sopi_match.groups():
                            sopi = sopi_match.group(1)
                        else:
                            sopi = sopi_match.group(0)
                        # SOPI geçerli mi kontrol et
                        if sopi and len(sopi) > 10 and (sopi.startswith('YA') or sopi.startswith('DA') or sopi.startswith('BA') or sopi.startswith('BI') or sopi.startswith('AN') or sopi.startswith('RK801') or sopi.startswith('RE801')):
                            print(f"  ✓ SOPI JavaScript'ten bulundu: {sopi[:30]}...")
                            break
                
                # Eğer hala bulunamadıysa, script tag'lerini kontrol et
                if not sopi:
                    script_tags = page_soup.find_all('script')
                    for script in script_tags:
                        if script.string:
                            # Önce değişken olarak SOPI'yi ara (daha güvenilir)
                            sopi_var_match = re.search(r'(?:var|let|const)\s+SOPI\s*=\s*["\']([^"\']+)["\']', script.string)
                            if sopi_var_match:
                                sopi = sopi_var_match.group(1)
                                print(f"  ✓ SOPI JavaScript değişkeninden bulundu: {sopi[:30]}...")
                                break
                            # Sonra pattern ile ara: Farklı mahkeme türleri için
                            sopi_match = re.search(r'(?:YA|DA|BA|BI|AN|RK|RE)801[CD]\w{20,}', script.string)
                            if sopi_match:
                                sopi = sopi_match.group(0)
                                print(f"  ✓ SOPI JavaScript pattern'inden bulundu: {sopi[:30]}...")
                                break
                
                # SOPI'den mahkeme türünü doğrula (eğer SOPI varsa)
                if sopi:
                    if sopi.startswith('YA801'):
                        category_address = "IITR.CaseLaw.YARGITAY_TR"
                    elif sopi.startswith('DA801'):
                        category_address = "IITR.CaseLaw.DANISTAY_TR"
                    elif sopi.startswith('BA801'):
                        category_address = "IITR.CaseLaw.BAM_TR"
                    elif sopi.startswith('BI801'):
                        category_address = "IITR.CaseLaw.BIM_TR"
                    elif sopi.startswith('AN801'):
                        category_address = "IITR.CaseLaw.ANAYASA_TR"
                    elif sopi.startswith('RE801'):
                        # Reklam Kurulu için
                        category_address = "IITR.CaseLaw.REKLAM_TR"
                    elif sopi.startswith('RK801'):
                        # Rekabet Kurulu için
                        category_address = "IITR.CaseLaw.REKABET_TR"
            
            if not sopi:
                print(f"  ⚠ SOPI bulunamadı, mevzuat bilgisi alınamayacak")
                print(f"  📄 URL: {url}")
                print(f"  💡 İpucu: URL pattern'i eşleşmedi ve JavaScript'te SOPI bulunamadı")
                return None
            
            print(f"  ✓ SOPI bulundu: {sopi}")
            print(f"  📍 CategoryAddress: {category_address}")
            
            # DocumentUri'yi URL'den al
            doc_uri = url.split('/')[-1] if '/' in url else ''
            
            # LoadLinkSidebar endpoint'ini çağır
            link_listings = [{
                "ElementId": "UILinkListings_MiniCrissCross",
                "Packages": [801, 802, 803, 8050, 8051, 8052, 8053, 8054, 8055, 8056, 8057, 8058],
                "CategoryAddressGroup": ["IITR"],
                "CategoryAddress": category_address,
                "ListingType": "Document2Segment_ByLinkTypeName",
                "LinkTypeCollection": ["varianta", "interpretacija", "sklic", "sorodnik", "abrogation"],
                "Direction": "Both",
                "IncludeEmbedded": "Not",
                "Selected": "None",
                "Sopi": sopi,
                "Title": title,
                "MajorVersion": "1",
                "DocumentUri": doc_uri
            }]
            
            uid = f"{sopi}_1False"
            
            # Title'ı URL encode et (JSON içinde)
            title_encoded = urllib.parse.quote(title, safe='')
            link_listings[0]['Title'] = title_encoded
            
            # linkListings'i JSON'a çevir
            link_listings_json = json.dumps(link_listings, ensure_ascii=False)
            # URL encode et (requests.get() çift encode yapmasın diye manuel encode ediyoruz)
            link_listings_encoded = urllib.parse.quote(link_listings_json, safe='')
            
            legislation_url = f"{self.base_url}/Link/LoadLinkSidebar"
            # URL'yi manuel oluştur (çift encode'u önlemek için)
            timestamp = int(__import__('time').time() * 1000)
            url_with_params = f"{legislation_url}?uid={uid}&linkListings={link_listings_encoded}&countersListings=[]&isPagePreview=False&lang=tr-TR&_={timestamp}"
            
            import sys
            sys.stdout.flush()
            
            # Headers ekle
            headers = {
                'Accept': 'application/json, text/javascript, */*; q=0.01',
                'X-Requested-With': 'XMLHttpRequest',
                'Referer': url  # Karar sayfasının URL'si
            }
            
            response = self.session.get(url_with_params, headers=headers, timeout=30)
            sys.stdout.flush()
            
            if response.status_code == 200:
                try:
                    # Response text'ten direkt HTML içeriğini çıkar (regex ile)
                    response_text = response.text
                    
                    # JSON parse et ve Content field'ını al
                    content_html = None
                    try:
                        # response.text'ten direkt parse et
                        data = json.loads(response_text)
                        # Eğer hala string ise, tekrar parse et (double-encoded JSON)
                        if isinstance(data, str):
                            data = json.loads(data)
                        # Content HTML'i al
                        if isinstance(data, list) and len(data) > 0:
                            content_html = data[0].get('Content', '')
                        elif isinstance(data, dict):
                            content_html = data.get('Content', '')
                    except json.JSONDecodeError as e:
                        print(f"  ⚠ JSON parse hatası: {e}")
                        # JSON parse başarısız, regex ile Content field'ını bul
                        import re
                        content_match = re.search(r'"Content":"([^"]*(?:\\.[^"]*)*)"', response_text)
                        if content_match:
                            content_html = content_match.group(1)
                            # Unicode escape'leri decode et
                            try:
                                content_html = content_html.encode('latin-1').decode('unicode_escape')
                            except:
                                pass
                    
                    # Content HTML'i decode et (hem JSON'dan hem regex'ten gelen için)
                    if not content_html:
                        print(f"  ⚠ Content HTML boş! Response text length: {len(response_text)}")
                        print(f"  📄 Response text (ilk 500 karakter): {response_text[:500]}")
                    
                    if content_html:
                        # json.loads() zaten unicode escape'leri decode ediyor (\u003c -> <)
                        # Ama HTML entity'leri decode etmek gerekiyor (&#252; -> ü, &#305; -> ı)
                        import html
                        try:
                            # HTML entity'leri decode et (&#252; -> ü, &#305; -> ı, vb.)
                            content_html = html.unescape(content_html)
                            print(f"  📝 Content HTML length (decoded): {len(content_html)}")
                        except Exception as decode_error:
                            # Eğer decode başarısız olursa, olduğu gibi kullan
                            pass
                        
                        if content_html:
                                # Response text'ten direkt regex ile mevzuat linklerini çıkar
                                legislation_list = []
                                import re
                                
                                # <a href="/mevzuat/..." title="..." pattern'ini bul
                                # HTML escape'leri decode edilmiş hali için pattern
                                link_pattern = r'<a\s+href="(/mevzuat/[^"]+)"\s+title="([^"]*)"'
                                matches = re.findall(link_pattern, content_html)
                                
                                for href, title in matches:
                                    # HTML entity'leri decode et (&#252; -> ü, &#305; -> ı, vb.)
                                    import html
                                    # content_html zaten html.unescape() ile decode edildi
                                    # Ama title regex ile çıkarıldığı için tekrar decode etmek gerekebilir
                                    title = html.unescape(title)
                                    # Eğer hala HTML entity'ler varsa (double-encoded), tekrar decode et
                                    if '&#' in title:
                                        title = html.unescape(title)
                                    full_url = href if href.startswith('http') else f"{self.base_url}{href}"
                                    # URL'den base URL'i çıkar
                                    base_url = "https://www.lexpera.com.tr/"
                                    if full_url.startswith(base_url):
                                        url_short = full_url[len(base_url):]
                                    else:
                                        url_short = full_url
                                    # Mevzuat bilgisini string formatında kaydet: "Title (URL)" - kısa URL ile
                                    legislation_text = f"{title.strip()} ({url_short})"
                                    legislation_list.append(legislation_text)
                                
                                # Eğer regex ile bulamadıysak, BeautifulSoup ile dene
                                if not legislation_list:
                                    legislation_soup = BeautifulSoup(content_html, 'html.parser')
                                    links = legislation_soup.find_all('a', href=lambda x: x and '/mevzuat/' in x)
                                    for link in links:
                                        href = link.get('href', '')
                                        link_title = link.get('title', '') or link.get_text(strip=True)
                                        if href and link_title:
                                            # HTML entity'leri decode et
                                            import html
                                            # content_html zaten html.unescape() ile decode edildi
                                            # Ama BeautifulSoup'dan gelen title'ı da decode et
                                            link_title = html.unescape(link_title)
                                            full_url = href if href.startswith('http') else f"{self.base_url}{href}"
                                            # URL'den base URL'i çıkar
                                            base_url = "https://www.lexpera.com.tr/"
                                            if full_url.startswith(base_url):
                                                url_short = full_url[len(base_url):]
                                            else:
                                                url_short = full_url
                                            # Mevzuat bilgisini string formatında kaydet: "Title (URL)" - kısa URL ile
                                            legislation_text = f"{link_title.strip()} ({url_short})"
                                            legislation_list.append(legislation_text)
                                
                                if legislation_list:
                                    print(f"  ✓ {len(legislation_list)} mevzuat bulundu")
                                    for leg in legislation_list[:3]:  # İlk 3'ünü göster
                                        leg_text = leg if isinstance(leg, str) else leg.get('title', 'N/A')
                                        print(f"     - {leg_text[:80]}")
                                    return legislation_list
                                else:
                                    print(f"  ⚠ Mevzuat linki bulunamadı (HTML içeriği: {len(content_html)} karakter)")
                                    print(f"  📄 Content HTML örneği (ilk 1000 karakter): {content_html[:1000]}")
                                    return []  # Boş liste döndür, None değil
                        else:
                            print(f"  ⚠ Content HTML decode edildikten sonra boş!")
                            return []  # Boş liste döndür, None değil
                    else:
                        print(f"  ⚠ Content HTML yok!")
                        return []  # Boş liste döndür, None değil
                except Exception as e:
                    print(f"  ⚠ Mevzuat parse hatası: {e}")
                    import traceback
                    traceback.print_exc()
            else:
                print(f"  ⚠ Mevzuat endpoint hatası: {response.status_code}")
            
            return None
            
        except Exception as e:
            print(f"  ⚠ Mevzuat bilgisi alınamadı: {e}")
            return None
    
    def create_context_for_thread(self):
        """Paralel indirme için thread-safe context oluştur - Her thread için yeni Playwright instance"""
        if not self.cookies:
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
            
            # Her thread için yeni context oluştur
            browser = playwright.chromium.launch(headless=True)
            context = browser.new_context()
            
            # Cookie'leri context'e ekle
            if self.cookies:
                temp_page = context.new_page()
                temp_page.goto(f"{self.base_url}/", wait_until="domcontentloaded", timeout=30000)
                context.add_cookies(self.cookies)
                temp_page.close()
            
            # Playwright instance'ını da döndür (cleanup için)
            return context, browser, playwright
        except Exception as e:
            print(f"  ⚠ Context oluşturma hatası: {e}")
            import traceback
            traceback.print_exc()
            return None
    
    def get_decision_detail(self, url: str, context=None, browser=None) -> Optional[Dict]:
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
            
            page = use_context.new_page()
            
            try:
                # Hızlandırma: networkidle yerine domcontentloaded kullan
                page.goto(url, wait_until="domcontentloaded", timeout=30000)
                page.wait_for_timeout(1000)  # 3 saniye yerine 1 saniye
                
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
                page.wait_for_timeout(2000)  # AJAX çağrısı için kısa bekleme
                
                # Eğer response henüz gelmediyse, reload yap (ama daha hızlı)
                if not document_responses:
                    page.reload(wait_until="domcontentloaded", timeout=30000)  # networkidle yerine domcontentloaded
                    page.wait_for_timeout(1000)  # 3 saniye yerine 1 saniye
                
                # AJAX içeriğini al
                for response in document_responses:
                    try:
                        content = response.text()
                        if content and len(content) > 100:
                            ajax_content = content
                            break
                    except:
                        continue
                
                # İçeriği parse et
                content = ""
                if ajax_content:
                    try:
                        ajax_soup = BeautifulSoup(ajax_content, 'html.parser')
                        content_wrapper = ajax_soup.find('div', class_='document-content-wrapper')
                        if content_wrapper:
                            paragraphs = content_wrapper.find_all(['p'], class_=lambda x: x and ('grounds-paragraph' in str(x) or 'verdict-paragraph' in str(x)))
                            if paragraphs:
                                content = '\n'.join([p.get_text(strip=True) for p in paragraphs if p.get_text(strip=True)])
                            else:
                                content = content_wrapper.get_text(separator='\n', strip=True)
                        else:
                            content = ajax_soup.get_text(separator='\n', strip=True)
                    except:
                        content = ajax_content.strip()
                
                # Fallback: Sayfa içeriğinden parse et
                if not content and page_soup:
                    content_divs = page_soup.find_all(['div', 'article', 'section'], class_=lambda x: x and any(
                        keyword in str(x).lower() for keyword in ['content', 'body', 'text', 'decision', 'karar']
                    ))
                    if content_divs:
                        content_div = max(content_divs, key=lambda x: len(x.text))
                        content = content_div.get_text(separator='\n', strip=True)
                
                # Eğer hala içerik yoksa, placeholder
                if not content:
                    content = "İçerik alınamadı"
                
                # Mevzuat bilgisini paralel al (sayfa kapatılmadan önce)
                # Not: Playwright page objesi thread-safe değil, bu yüzden page_soup'u kullanıyoruz
                import sys
                sys.stdout.flush()
                
                legislation = None  # Varsayılan olarak None
                
                # Mevzuat bilgisini almak için flag kontrolü (hızlandırma için devre dışı)
                if self.fetch_legislation:
                    # Paralel mevzuat alma için thread kullan
                    # page_soup zaten hazır, page objesi sadece API çağrısı için gerekli
                    legislation_queue = queue.Queue()
                    
                    def get_legislation_parallel():
                        """Mevzuat bilgisini paralel thread'de al"""
                        try:
                            # page_soup zaten hazır, page objesi API çağrısı için gerekli
                            # Ancak thread-safe olmadığı için sadece page_soup kullanıyoruz
                            leg_result = self.get_legislation_info(page, url, title_text, page_soup)
                            legislation_queue.put(leg_result)
                        except Exception as e:
                            legislation_queue.put(None)
                    
                    # Mevzuat thread'ini başlat (içerik parse edilirken paralel çalışır)
                    legislation_thread = threading.Thread(target=get_legislation_parallel, daemon=True)
                    legislation_thread.start()
                    
                    # İçerik parse işlemleri devam ederken mevzuat thread'i çalışıyor
                    # Thread'in bitmesini bekle (max 5 saniye timeout)
                    legislation_thread.join(timeout=5.0)
                    
                    # Mevzuat sonucunu al (varsa)
                    try:
                        legislation = legislation_queue.get_nowait()
                    except queue.Empty:
                        legislation = None
                    
                    sys.stdout.flush()
                    if legislation:
                        print(f"  ✅ Mevzuat bilgisi başarıyla alındı: {len(legislation)} adet")
                        for leg in legislation:
                            leg_text = leg if isinstance(leg, str) else leg.get('title', 'N/A')
                            print(f"     - {leg_text[:80]}")
                        print(f"  🔍 DEBUG: legislation type: {type(legislation)}, length: {len(legislation) if legislation else 0}")
                    else:
                        print(f"  ⚠ Mevzuat bilgisi alınamadı")
                    sys.stdout.flush()
                else:
                    # Mevzuat bilgisi devre dışı (hızlandırma için)
                    print(f"  ⚡ Mevzuat bilgisi atlandı (hızlandırma için - fetch_legislation=False)")
                    sys.stdout.flush()
                
                # Sayfayı kapat
                try:
                    page.close()
                except:
                    pass
                
                # Debug: legislation değerini kontrol et
                print(f"  🔍 DEBUG: result oluşturulmadan önce legislation: {type(legislation)}, length: {len(legislation) if legislation else 0}")
                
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
                
                print(f"  🔍 DEBUG: result oluşturulduktan sonra legislation: {type(result.get('legislation'))}, length: {len(result.get('legislation', []))}")
                
                # Performans ölçümü
                elapsed_time = time.time() - start_time
                print(f"  ⏱️  Karar indirme süresi: {elapsed_time:.2f} saniye")
                
                return result
                
            except Exception as e:
                page.close()
                elapsed_time = time.time() - start_time
                print(f"  ✗ Karar detayı hatası: {e} (süre: {elapsed_time:.2f} saniye)")
                return None
            finally:
                # Paralel context kullanılıyorsa sayfayı kapat (context'i kapatma, sadece sayfa)
                if context and page:
                    try:
                        page.close()
                    except:
                        pass
                
        except Exception as e:
            print(f"  ✗ Karar detayı hatası: {e}")
            return None
    
    def get_filepath_from_url(self, url: str) -> Optional[str]:
        """URL'den dosya yolunu oluştur (kontrol için) - mahkeme klasörü ile"""
        if not url:
            return None
        
        import re
        
        # Base URL'i çıkar
        base_url = "https://www.lexpera.com.tr/"
        if url.startswith(base_url):
            relative_path = url[len(base_url):]
        else:
            relative_path = url
        
        # Path parçalarını al
        path_parts = relative_path.rstrip('/').split('/')
        if len(path_parts) < 2:
            return None
        
        # Son kısım dosya adı (örn: 20-hukuk-dairesi-e-2016-12015-k-2016-11480-t-29-11-2016)
        file_name = path_parts[-1]
        
        # Dizin yolu (örn: ictihat/yargitay)
        dir_path = '/'.join(path_parts[:-1])
        
        # Mahkeme bilgisini ve karar bilgisini ayır
        # Hukuk Genel Kurulu: hukuk-genel-kurulu-e-... veya hgk-e-...
        # Yargıtay: 20-hukuk-dairesi-e-... veya 8-hd-e-...
        # Danıştay: 5-daire-e-...
        mahkeme_match = None
        karar_part = None
        
        # Hukuk Genel Kurulu: hukuk-genel-kurulu-e-... veya hgk-e-... (baştan veya herhangi bir yerden)
        hgk_match = re.search(r'(hukuk-genel-kurulu|hgk)-e-(.+)$', file_name)
        if hgk_match:
            karar_part = hgk_match.group(2)
            mahkeme_match = "hukuk-genel-kurulu"
        else:
            # Yargıtay: (\d+)-hukuk-dairesi-e- veya (\d+)-hd-e- (URL'in herhangi bir yerinde, en son eşleşen)
            # Örnek: yargitay-11-hukuk-dairesi-...-11-hukuk-dairesi-e-2021-1765-k-2022
            yargitay_match = re.search(r'(\d+)-(hukuk-dairesi|hd)-e-(.+)$', file_name)
            if yargitay_match:
                daire_no = yargitay_match.group(1)
                mahkeme_type = yargitay_match.group(2)
                karar_part = yargitay_match.group(3)
                # Normalize: 8-hd -> 8-hukuk-dairesi
                if mahkeme_type == 'hd':
                    mahkeme_name = f"{daire_no}-hukuk-dairesi"
                else:
                    mahkeme_name = f"{daire_no}-{mahkeme_type}"
                mahkeme_match = mahkeme_name
            else:
                # Danıştay: (\d+)-daire-e-... (URL'in herhangi bir yerinde, en son eşleşen)
                danistay_match = re.search(r'(\d+)-daire-e-(.+)$', file_name)
                if danistay_match:
                    daire_no = danistay_match.group(1)
                    karar_part = danistay_match.group(2)
                    mahkeme_match = f"{daire_no}-daire"
        
        if mahkeme_match and karar_part:
            # Mahkeme klasörü ile yeni yapı
            # P:\EVG_data/ictihat/yargitay/20-hukuk-dairesi/e-2016-12015-k-2016-11480-t-29-11-2016.json
            json_filename = f"{karar_part}.json"
            folder_path = os.path.join(self.archive_path, dir_path, mahkeme_match)
        else:
            # Eski format (mahkeme bilgisi yoksa)
            json_filename = f"{file_name}.json"
            folder_path = os.path.join(self.archive_path, dir_path)
        
        return os.path.join(folder_path, json_filename)
    
    def save_to_json(self, data: List[Dict], filename: str, url: str = None):
        """JSON olarak kaydet - URL'ye göre klasör yapısı oluşturur (mahkeme klasörü ile)"""
        import re
        
        # Base URL'i çıkar ve klasör yolu oluştur
        if url:
            # https://www.lexpera.com.tr/ kısmını çıkar
            base_url = "https://www.lexpera.com.tr/"
            if url.startswith(base_url):
                relative_path = url[len(base_url):]
            else:
                relative_path = url
            
            # Path parçalarını al
            path_parts = relative_path.rstrip('/').split('/')
            if len(path_parts) > 1:
                # Son kısım dosya adı (örn: 20-hukuk-dairesi-e-2016-12015-k-2016-11480-t-29-11-2016)
                file_name = path_parts[-1]
                # Dizin yolu (örn: ictihat/yargitay)
                dir_path = '/'.join(path_parts[:-1])
                
                # Mahkeme bilgisini ve karar bilgisini ayır
                # Yargıtay: 20-hukuk-dairesi-e-... veya 8-hd-e-...
                # Danıştay: 5-daire-e-...
                mahkeme_match = None
                karar_part = None
                
                # Hukuk Genel Kurulu: hukuk-genel-kurulu-e-... veya hgk-e-... (baştan veya herhangi bir yerden)
                hgk_match = re.search(r'(hukuk-genel-kurulu|hgk)-e-(.+)$', file_name)
                if hgk_match:
                    karar_part = hgk_match.group(2)
                    mahkeme_match = "hukuk-genel-kurulu"
                else:
                    # Yargıtay: (\d+)-hukuk-dairesi-e- veya (\d+)-hd-e- (URL'in herhangi bir yerinde, en son eşleşen)
                    # Örnek: yargitay-11-hukuk-dairesi-...-11-hukuk-dairesi-e-2021-1765-k-2022
                    yargitay_match = re.search(r'(\d+)-(hukuk-dairesi|hd)-e-(.+)$', file_name)
                    if yargitay_match:
                        daire_no = yargitay_match.group(1)
                        mahkeme_type = yargitay_match.group(2)
                        karar_part = yargitay_match.group(3)
                        # Normalize: 8-hd -> 8-hukuk-dairesi
                        if mahkeme_type == 'hd':
                            mahkeme_name = f"{daire_no}-hukuk-dairesi"
                        else:
                            mahkeme_name = f"{daire_no}-{mahkeme_type}"
                        mahkeme_match = mahkeme_name
                    else:
                        # Danıştay: (\d+)-daire-e-... (URL'in herhangi bir yerinde, en son eşleşen)
                        danistay_match = re.search(r'(\d+)-daire-e-(.+)$', file_name)
                        if danistay_match:
                            daire_no = danistay_match.group(1)
                            karar_part = danistay_match.group(2)
                            mahkeme_match = f"{daire_no}-daire"
                
                if mahkeme_match and karar_part:
                    # Mahkeme klasörü ile yeni yapı
                    # P:\EVG_data/ictihat/yargitay/20-hukuk-dairesi/e-2016-12015-k-2016-11480-t-29-11-2016.json
                    json_filename = f"{karar_part}.json"
                    folder_path = os.path.join(self.archive_path, dir_path, mahkeme_match)
                else:
                    # Eski format (mahkeme bilgisi yoksa)
                    json_filename = f"{file_name}.json"
                    folder_path = os.path.join(self.archive_path, dir_path)
            else:
                # Tek seviye ise (örn: ictihat)
                folder_path = os.path.join(self.archive_path, path_parts[0])
                json_filename = filename
        else:
            # URL yoksa varsayılan klasörü kullan
            folder_path = self.archive_path
            json_filename = filename
        
        # Klasörü oluştur
        os.makedirs(folder_path, exist_ok=True)
        filepath = os.path.join(folder_path, json_filename)
        
        # Dosya zaten varsa atla (mevcut durumu koru)
        if os.path.exists(filepath):
            with self.print_lock:  # Thread-safe print
                print(f"  ⏭️  Zaten mevcut, atlanıyor: {filepath}")
            return filepath  # Mevcut dosya yolunu döndür
        
        with open(filepath, 'w', encoding='utf-8') as f:
            json.dump(data, f, indent=2, ensure_ascii=False)
        
        with self.print_lock:  # Thread-safe print
            print(f"  ✓ JSON kaydedildi: {filepath}")
        return filepath  # HTML çevirme için dosya yolunu döndür
    
    def json_to_html(self, json_file: str) -> Optional[str]:
        """JSON dosyasını HTML'e çevir"""
        try:
            with open(json_file, 'r', encoding='utf-8') as f:
                data = json.load(f)
            
            if isinstance(data, list):
                if len(data) == 0:
                    return None
                decision = data[0]
            else:
                decision = data
            
            title = decision.get('title', 'Karar')
            url = decision.get('url', '#')
            content = decision.get('content', 'İçerik bulunamadı')
            metadata = decision.get('metadata', {})
            legislation = decision.get('legislation', [])
            
            html_content = f"""<!DOCTYPE html>
<html lang="tr">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>{title}</title>
    <style>
        * {{
            margin: 0;
            padding: 0;
            box-sizing: border-box;
        }}
        body {{
            font-family: 'Segoe UI', Tahoma, Geneva, Verdana, sans-serif;
            line-height: 1.6;
            background: linear-gradient(135deg, #667eea 0%, #764ba2 100%);
            min-height: 100vh;
            padding: 20px;
        }}
        .container {{
            max-width: 1400px;
            margin: 0 auto;
            background-color: white;
            padding: 40px;
            border-radius: 12px;
            box-shadow: 0 10px 40px rgba(0,0,0,0.2);
            display: flex;
            gap: 30px;
        }}
        .main-content {{
            flex: 1;
            min-width: 0;
        }}
        .sidebar {{
            width: 300px;
            flex-shrink: 0;
        }}
        h1 {{
            color: #2c3e50;
            border-bottom: 4px solid #667eea;
            padding-bottom: 15px;
            margin-bottom: 30px;
            font-size: 28px;
        }}
        .metadata {{
            background: linear-gradient(135deg, #f5f7fa 0%, #c3cfe2 100%);
            padding: 20px;
            border-radius: 8px;
            margin-bottom: 30px;
            box-shadow: 0 2px 8px rgba(0,0,0,0.1);
        }}
        .metadata-item {{
            margin: 10px 0;
            display: flex;
            align-items: flex-start;
        }}
        .metadata-label {{
            font-weight: bold;
            color: #34495e;
            min-width: 120px;
            margin-right: 10px;
        }}
        .metadata-value {{
            color: #555;
            flex: 1;
        }}
        .url {{
            word-break: break-all;
            color: #667eea;
            text-decoration: none;
            transition: color 0.3s;
        }}
        .url:hover {{
            color: #764ba2;
            text-decoration: underline;
        }}
        .content {{
            white-space: pre-wrap;
            font-size: 15px;
            line-height: 2;
            color: #2c3e50;
            background-color: #fafbfc;
            padding: 30px;
            border-radius: 8px;
            border-left: 5px solid #667eea;
            box-shadow: 0 2px 8px rgba(0,0,0,0.05);
            font-family: 'Georgia', 'Times New Roman', serif;
        }}
        .legislation-box {{
            background: linear-gradient(135deg, #f5f7fa 0%, #c3cfe2 100%);
            padding: 20px;
            border-radius: 8px;
            box-shadow: 0 2px 8px rgba(0,0,0,0.1);
            position: sticky;
            top: 20px;
        }}
        .legislation-title {{
            font-weight: bold;
            color: #34495e;
            font-size: 18px;
            margin-bottom: 15px;
            padding-bottom: 10px;
            border-bottom: 2px solid #667eea;
        }}
        .legislation-list {{
            list-style: none;
        }}
        .legislation-item {{
            margin: 10px 0;
            padding: 10px;
            background-color: white;
            border-radius: 5px;
            border-left: 3px solid #667eea;
        }}
        .legislation-item a {{
            color: #667eea;
            text-decoration: none;
            font-size: 14px;
            display: block;
            transition: color 0.3s;
        }}
        .legislation-item a:hover {{
            color: #764ba2;
        }}
        @media (max-width: 1024px) {{
            .container {{
                flex-direction: column;
            }}
            .sidebar {{
                width: 100%;
            }}
            .legislation-box {{
                position: static;
            }}
        }}
    </style>
</head>
<body>
    <div class="container">
        <div class="main-content">
            <h1>{title}</h1>
            
            <div class="metadata">
                <div class="metadata-item">
                    <span class="metadata-label">URL:</span>
                    <span class="metadata-value">
                        <a href="{url}" target="_blank" class="url">{url}</a>
                    </span>
                </div>
"""
            
            for key, value in metadata.items():
                label = key.replace('_', ' ').title()
                html_content += f"""
                <div class="metadata-item">
                    <span class="metadata-label">{label}:</span>
                    <span class="metadata-value">{value}</span>
                </div>
"""
            
            html_content += f"""
            </div>
            
            <div class="content">{content}</div>
        </div>
"""
            
            # Mevzuat sidebar'ı
            if legislation:
                html_content += """
        <div class="sidebar">
            <div class="legislation-box">
                <div class="legislation-title">📚 Mevzuat</div>
                <ul class="legislation-list">
"""
                for leg in legislation:
                    # Legislation string veya dict olabilir
                    if isinstance(leg, str):
                        # String formatı: "Başlık (URL)"
                        if '(' in leg and ')' in leg:
                            parts = leg.rsplit('(', 1)
                            leg_title = parts[0].strip()
                            leg_url = parts[1].rstrip(')').strip()
                        else:
                            leg_title = leg
                            leg_url = '#'
                    else:
                        # Dict formatı
                        leg_title = leg.get('title', '')
                        leg_url = leg.get('url', '#')
                    html_content += f"""
                    <li class="legislation-item">
                        <a href="{leg_url}" target="_blank">{leg_title}</a>
                    </li>
"""
                html_content += """
                </ul>
            </div>
        </div>
"""
            
            html_content += """
    </div>
</body>
</html>
"""
            
            html_file = Path(json_file).with_suffix('.html')
            with open(html_file, 'w', encoding='utf-8') as f:
                f.write(html_content)
            
            return str(html_file)
            
        except Exception as e:
            print(f"  ✗ HTML oluşturma hatası: {e}")
            return None
    
    def cleanup(self, close_browser=False):
        """Playwright ve context'i temizle"""
        try:
            if close_browser:
                # Tarayıcıyı kapat
                if self.context:
                    for page in self.context.pages:
                        if not page.is_closed():
                            page.close()
                    self.context.close()
                # Browser instance'ını kapat (normal browser context için)
                if self.browser:
                    self.browser.close()
                if self.playwright:
                    self.playwright.stop()
            else:
                # Sadece sayfaları kapat, context'i açık bırak (tarayıcı açık kalır)
                if self.context:
                    for page in self.context.pages:
                        if not page.is_closed():
                            page.close()
        except:
            pass


def main():
    import sys
    
    try:
        print("\n" + "=" * 50)
        print("LEXPERA İçtihat Arama ve Görüntüleme")
        print("=" * 50)
        print("🚀 Script başlatılıyor...\n")
        
        scraper = IctihatScraper()
        
        # Cookie'leri al
        print("🍪 Cookie'ler alınıyor...")
        if not scraper.get_cookies_from_browser():
            print("✗ Cookie'ler alınamadı. Çıkılıyor...")
            scraper.cleanup(close_browser=True)
            print("\n" + "=" * 50)
            input("Çıkmak için Enter'a basın... ")
            return
        
        print("\n✅ Cookie'ler başarıyla alındı!\n")
        
        # Optimizasyon durumunu göster
        print("⚡ Hızlandırma Optimizasyonları:")
        print(f"   - Mevzuat bilgisi: {'Aktif' if scraper.fetch_legislation else 'Devre dışı (hızlandırma için)'}")
        print(f"   - Rate limiting: Kaldırıldı (hızlandırma için)")
        print()
        
        # Döngü - birden fazla arama yapabilmek için
        while True:
            print("\n" + "=" * 50)
            print("🔍 Yeni arama yapmak için kelime girin")
            print("   (Çıkmak için 'çık' veya 'exit' yazın)")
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
            
            # Checkpoint dosyası yolu (query'ye göre)
            checkpoint_file = os.path.join(scraper.archive_path, f"checkpoint_{query}.json")
            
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
            
            # Tüm sonuçları al (pagination ile - 10'ar 10'ar sayfa grupları)
            # Her 10 sayfada bir, o sayfalardaki kararları indirip kaydet
            print(f"\n📥 Sonuçlar alınıyor (pagination ile - 10'ar 10'ar sayfa grupları)...")
            page = start_page
            max_results = None  # Limit yok - tüm kararlar indirilecek
            batch_size = 10  # Her seferinde 10 sayfa işle
            
            # Paralel kaydetme için thread pool (tüm batch'ler için aynı)
            save_executor = ThreadPoolExecutor(max_workers=5)  # 5 paralel kaydetme
            
            # Paralel indirme için normal threading.Thread kullan (ThreadPoolExecutor asyncio ile çakışıyor)
            parallel_download_workers = 10  # Paralel indirme sayısı
            
            # Thread-local context'ler için storage
            thread_contexts = {}  # thread_id -> (context, browser, playwright)
            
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
                    
                    # Rate limiting kaldırıldı (hızlandırma için)
                    # import time
                    # time.sleep(0.2)  # Kaldırıldı - log: Rate limiting devre dışı
                
                # 10 sayfalık grup tamamlandı
                if batch_results_count > 0:
                    print(f"✓ Sayfa grubu {batch_start}-{page-1} tamamlandı: {batch_results_count} sonuç")
                
                # Bu batch'teki kararları indir ve kaydet
                if batch_results_list:
                    import time as time_module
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
                        
                        # Thread-local context oluştur (ilk kullanımda)
                        if thread_id not in thread_contexts:
                            context_browser_playwright = scraper.create_context_for_thread()
                            if context_browser_playwright:
                                thread_contexts[thread_id] = context_browser_playwright
                            else:
                                return
                        
                        context, browser, playwright = thread_contexts[thread_id]
                        
                        while True:
                            try:
                                # Queue'dan iş al
                                item = download_queue.get(timeout=1)
                                if item is None:  # Poison pill - thread'i sonlandır
                                    break
                                
                                result_item, processed_count = item
                                
                                # Dosya zaten varsa atla
                                filepath = scraper.get_filepath_from_url(result_item['url'])
                                if filepath and os.path.exists(filepath):
                                    with scraper.print_lock:
                                        if max_results:
                                            print(f"  ⏭️  [{processed_count}/{max_results}] Zaten mevcut: {result_item['title'][:50]}...")
                                        else:
                                            print(f"  ⏭️  [{processed_count}] Zaten mevcut: {result_item['title'][:50]}...")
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
                            completed += 1
                            
                            # "Zaten mevcut" durumunu kontrol et
                            if decision_detail == 'SKIP':
                                # Zaten mevcut, atlandı - başka bir şey yapma
                                continue
                            
                            if decision_detail and result_item:
                                # Dosya adı oluşturmak için tam URL'yi kullan (url_full varsa)
                                decision_url_full = decision_detail.get('url_full', '')
                                decision_url = decision_detail.get('url', '')
                                
                                # URL'den dosya adı oluştur (tam URL varsa onu kullan)
                                url_for_filename = decision_url_full if decision_url_full else decision_url
                                if not url_for_filename:
                                    url_for_filename = result_item.get('url', '')
                                
                                if url_for_filename:
                                    base_url = "https://www.lexpera.com.tr/"
                                    if url_for_filename.startswith(base_url):
                                        relative_path = url_for_filename[len(base_url):]
                                        path_parts = relative_path.rstrip('/').split('/')
                                        if len(path_parts) > 1:
                                            file_name = path_parts[-1]
                                            filename = f"{file_name}.json"
                                        else:
                                            filename = f"decision_{total_processed}.json"
                                    else:
                                        # Zaten kısa URL ise
                                        path_parts = url_for_filename.rstrip('/').split('/')
                                        if len(path_parts) > 1:
                                            file_name = path_parts[-1]
                                            filename = f"{file_name}.json"
                                        else:
                                            filename = f"decision_{total_processed}.json"
                                else:
                                    filename = f"decision_{total_processed}.json"
                                
                                # url_full'u result'tan çıkar (JSON'da sadece kısa URL olsun)
                                decision_detail_clean = decision_detail.copy()
                                decision_detail_clean.pop('url_full', None)
                                
                                # Paralel kaydetme - thread pool'a gönder
                                save_future = save_executor.submit(
                                    scraper.save_to_json, 
                                    [decision_detail_clean], 
                                    filename, 
                                    url_for_filename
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
                    
                    # Thread context'lerini temizle (batch sonunda)
                    for thread_id, (context, browser, playwright) in thread_contexts.items():
                        try:
                            context.close()
                            browser.close()
                            playwright.stop()  # Playwright instance'ını da kapat
                        except:
                            pass
                    thread_contexts.clear()
                    
                    # Bu batch'in kaydetme işlemlerinin bitmesini bekle
                    if save_futures:
                        print(f"\n⏳ Sayfa grubu {batch_start}-{page-1}: {len(save_futures)} dosya kaydediliyor...")
                        # Tüm kaydetme işlemlerinin bitmesini bekle
                        for future in save_futures:
                            try:
                                future.result()  # İşlemin bitmesini bekle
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
            print(f"📂 Dosyalar: {scraper.archive_path} klasöründe")
            print(f"📌 Checkpoint dosyası korunuyor: {checkpoint_file}")
            
            print("\n" + "-" * 50)
            break  # İşlem tamamlandı, döngüden çık
    
    except KeyboardInterrupt:
        print("\n\n⚠ Script kullanıcı tarafından durduruldu!")
    except Exception as e:
        print(f"\n\n✗ Beklenmeyen hata: {e}")
        import traceback
        traceback.print_exc()


if __name__ == "__main__":
    main()

