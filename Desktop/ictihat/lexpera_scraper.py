"""
LEXPERA İçtihat Arama ve Arşivleme Scripti
Playwright ile otomatik cookie yönetimi
"""
from playwright.sync_api import sync_playwright
import requests
import json
from bs4 import BeautifulSoup
import os
from typing import List, Dict, Optional

class LexperaScraper:
    def __init__(self):
        self.base_url = "https://www.lexpera.com.tr"
        self.session = requests.Session()
        self.browser_context_path = "./browser_context"  # Tarayıcı profilini buraya kaydet
        self.playwright = None  # Playwright instance'ını sakla
        self.context = None  # Browser context'i sakla
        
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
        """Playwright ile tarayıcı profilinden cookie'leri al"""
        # with bloğunu kullanmıyoruz çünkü kullanıcı giriş yapana kadar açık kalmalı
        self.playwright = sync_playwright().start()
        p = self.playwright
        # Persistent context kullan (bir kez giriş yap, sonra otomatik)
        if os.path.exists(self.browser_context_path):
            # Daha önce giriş yapılmış, profil var
            print("🔍 Mevcut tarayıcı profili bulundu...")
            self.context = p.chromium.launch_persistent_context(
                user_data_dir=self.browser_context_path,
                headless=False
            )
            context = self.context
            page = context.new_page()
            
            # Önce giriş sayfasına git ve cookie kontrolü yap
            try:
                print("   🔍 Giriş sayfasına gidiliyor (cookie kontrolü)...")
                page.goto(f"{self.base_url}/Login/", wait_until="domcontentloaded", timeout=30000)
                page.wait_for_timeout(2000)  # Sayfa yüklenmesi için bekle
                print("   ✓ Giriş sayfası yüklendi")
            except Exception as e:
                print(f"⚠ Giriş sayfası yüklenirken hata: {e}")
                # Devam et, cookie'leri almaya çalış
            
            # Cookie'leri kontrol et
            cookies = context.cookies()
            
            # Giriş kontrolü - .AspNet.ApplicationCookie varsa giriş yapılmış demektir
            has_login_cookie = False
            for cookie in cookies:
                if cookie.get('name') == '.AspNet.ApplicationCookie':
                    has_login_cookie = True
                    break
            
            if not has_login_cookie:
                print("⚠ Giriş yapılmamış!")
                print("   📝 Lütfen tarayıcıda giriş yapın...")
                print("   ⏸️  Giriş yaptıktan sonra buraya dönüp Enter'a basın...\n")
                
                # Kullanıcı giriş yapana kadar bekle
                try:
                    input("   [Giriş yaptıktan sonra Enter'a basın] ")
                except (KeyboardInterrupt, EOFError):
                    print("\n   ⚠ İptal edildi.")
                    return False
                
                # Giriş yaptıktan sonra tekrar kontrol et
                print("   🔍 Giriş kontrol ediliyor...")
                page.goto(f"{self.base_url}/Login/", wait_until="domcontentloaded", timeout=30000)
                page.wait_for_timeout(2000)  # Cookie'lerin yüklenmesi için bekle
                
                # Cookie'leri tekrar al
                cookies = context.cookies()
                has_login_cookie = False
                for cookie in cookies:
                    if cookie.get('name') == '.AspNet.ApplicationCookie':
                        has_login_cookie = True
                        break
                
                if not has_login_cookie:
                    print("⚠ Hala giriş yapılmamış. Lütfen tekrar deneyin.")
                    return False
                
                print("   ✓ Giriş yapıldı!")
            
            # Sonra arama sayfasına git (giriş yapıldıktan sonra)
            try:
                print("   🔍 Arama sayfasına gidiliyor...")
                page.goto(f"{self.base_url}/ictihat/arama", wait_until="domcontentloaded", timeout=30000)
                page.wait_for_timeout(2000)  # Sayfa yüklenmesi için bekle
                print("   ✓ Arama sayfası yüklendi")
            except Exception as e:
                print(f"⚠ Arama sayfası yüklenirken hata: {e}")
                # Devam et, cookie'leri almaya çalış
            
            # Cookie'leri tekrar al (giriş yapıldıktan sonra)
            cookies = context.cookies()
            
            # Cookie'leri requests session'a aktar
            cookie_count = 0
            for cookie in cookies:
                if 'lexpera.com.tr' in cookie.get('domain', ''):
                    self.session.cookies.set(
                        cookie['name'],
                        cookie['value'],
                        domain=cookie.get('domain', '.lexpera.com.tr')
                    )
                    cookie_count += 1
            
            # Sayfayı açık bırak - kullanıcı görebilir
            # page.close() çağırmıyoruz çünkü sekme kapanmasın
            
            if cookie_count > 0:
                print(f"✓ Mevcut tarayıcı profilinden {cookie_count} cookie alındı")
                print(f"✓ Giriş yapılmış (ApplicationCookie mevcut)")
                # Context'i ve Playwright'ı açık bırak - tarayıcı açık kalacak
                # NOT: p.stop() çağırmıyoruz çünkü bu tarayıcıyı kapatır
                # Context otomatik olarak script sonlandığında kapanır
                return True
            else:
                print("⚠ Cookie bulunamadı. Giriş yapılmamış olabilir.")
                # Context'i açık bırak, kullanıcı giriş yapabilir
                return False
        else:
            # İlk kez - kullanıcı manuel giriş yapacak
            print("🌐 İlk kez çalıştırılıyor...")
            print("   Tarayıcı açılacak, lütfen LEXPERA'ya giriş yapın.")
            print("   ⚠ ÖNEMLİ: Giriş yapana kadar tarayıcıyı kapatmayın!\n")
            
            try:
                self.context = p.chromium.launch_persistent_context(
                    user_data_dir=self.browser_context_path,
                    headless=False
                )
                context = self.context
                page = context.new_page()
                
                # Giriş sayfasına git
                try:
                    page.goto(f"{self.base_url}/Login/", wait_until="domcontentloaded", timeout=30000)
                    page.wait_for_timeout(2000)  # Sayfa yüklenmesi için bekle
                    print("   ⏳ Giriş sayfası açıldı.")
                    print("   📝 Lütfen giriş yapın...")
                    print("   ⏸️  Giriş yaptıktan sonra buraya dönüp Enter'a basın...\n")
                except Exception as e:
                    print(f"   ⚠ Giriş sayfası yüklenirken hata: {e}")
                    print("   📝 Tarayıcı açık, lütfen manuel olarak LEXPERA'ya giriş yapın...")
                print("   ⏸️  Giriş yaptıktan sonra buraya dönüp Enter'a basın...\n")
                
                # Kullanıcı giriş yapana kadar bekle
                try:
                    input("   [Giriş yaptıktan sonra Enter'a basın] ")
                except (KeyboardInterrupt, EOFError):
                    print("\n   ⚠ İptal edildi.")
                    # Context'i açık bırak
                    return False
                
                # Önce giriş sayfasına git (cookie'lerin tam yüklendiğinden emin ol)
                print("   🔍 Giriş kontrol ediliyor...")
                try:
                    page.goto(f"{self.base_url}/Login/", wait_until="domcontentloaded", timeout=30000)
                    page.wait_for_timeout(2000)  # Cookie'lerin yüklenmesi için bekle
                    print("   ✓ Giriş sayfası yüklendi (cookie kontrolü)")
                except Exception as e:
                    print(f"   ⚠ Giriş sayfası yüklenirken hata: {e}")
                
                # Sonra arama sayfasına git
                page.goto(f"{self.base_url}/ictihat/arama", wait_until="domcontentloaded", timeout=30000)
                page.wait_for_timeout(2000)  # Sayfa yüklenmesi için bekle
                
                # Cookie'leri al
                cookies = context.cookies()
                
                # Giriş kontrolü - .AspNet.ApplicationCookie varsa giriş yapılmış demektir
                has_login_cookie = False
                for cookie in cookies:
                    if cookie.get('name') == '.AspNet.ApplicationCookie':
                        has_login_cookie = True
                        break
                
                if not has_login_cookie:
                    print("⚠ Giriş yapılmamış! Lütfen tarayıcıda giriş yapın.")
                    print("   Giriş yaptıktan sonra scripti tekrar çalıştırın.")
                    # Context'i açık bırak, kullanıcı giriş yapabilir
                    return False
                
                # Cookie'leri requests session'a aktar
                cookie_count = 0
                for cookie in cookies:
                    if 'lexpera.com.tr' in cookie.get('domain', ''):
                        self.session.cookies.set(
                            cookie['name'],
                            cookie['value'],
                            domain=cookie.get('domain', '.lexpera.com.tr')
                        )
                        cookie_count += 1
                
                # Sayfayı açık bırak - kullanıcı görebilir
                # page.close() çağırmıyoruz çünkü sekme kapanmasın
                
                if cookie_count > 0:
                    print(f"✓ Giriş yapıldı, {cookie_count} cookie kaydedildi. Artık otomatik kullanılacak!")
                    print(f"✓ Giriş yapılmış (ApplicationCookie mevcut)")
                    # Context'i açık bırak - tarayıcı açık kalacak
                    # NOT: p.stop() çağırmıyoruz çünkü bu tarayıcıyı kapatır
                    return True
                else:
                    print("⚠ Cookie bulunamadı. Giriş yapılmamış olabilir.")
                    print("   Lütfen scripti tekrar çalıştırıp giriş yapın.")
                    # Context'i açık bırak, kullanıcı giriş yapabilir
                    return False
            except Exception as e:
                print(f"✗ Hata oluştu: {e}")
                import traceback
                traceback.print_exc()
                # Context'i açık bırak, kullanıcı manuel kapatabilir
                return False
    
    def search(self, query: str) -> Optional[Dict]:
        """Arama yap ve sonuç sayılarını al"""
        import sys
        from urllib.parse import quote_plus
        
        # Query'yi URL encode et
        encoded_query = quote_plus(query)
        url = f"{self.base_url}/Search/GetSearchTabsCounter/?_SearchQuery={encoded_query}"
        
        try:
            print(f"🔍 Arama yapılıyor: '{query}'...")
            sys.stdout.flush()
            response = self.session.post(url, json={}, timeout=30)
            
            if response.status_code == 200:
                data = response.json()
                print(f"\n📊 Arama Sonuçları ('{query}'):")
                print(f"  - Mevzuat: {data.get('Legislation', {}).get('Hits', 0):,}")
                print(f"  - İçtihat: {data.get('CaseLaw', {}).get('Hits', 0):,}")
                print(f"  - Literatür: {data.get('Literature', {}).get('Hits', 0):,}")
                print(f"  - Örnekler: {data.get('Template', {}).get('Hits', 0):,}")
                sys.stdout.flush()
                return data
            else:
                print(f"✗ Arama hatası: {response.status_code}")
                print(f"   Response: {response.text[:200]}")
                return None
        except Exception as e:
            print(f"✗ Arama hatası: {e}")
            import traceback
            traceback.print_exc()
            return None
    
    def get_search_results(self, query: str, search_type: str = "CaseLaw", page: int = 1) -> Optional[str]:
        """Arama sonuçlarını al - Doğru format ile API'ye istek gönder"""
        import sys
        import time
        from urllib.parse import quote_plus
        
        # Gerçek format: SearchQuery _spvData[0].SFL içinde {"N":"SearchQuery","V":["query"]} formatında olmalı
        # Terminal çıktısından görülen gerçek format:
        # {
        #   "ResultElementId":"#CaseLaw",
        #   "ClearFirst":1,
        #   "_spvData":[{
        #     "ST":"CaseLaw",
        #     "SFL":[
        #       {"N":"Page","V":[1]},
        #       {"N":"PageSize","V":["10"]},
        #       {"N":"SearchQuery","V":["aile"]},
        #       {"N":"EnableHighlighter","V":[true]},
        #       ...
        #     ]
        #   }]
        # }
        
        # Doğru payload formatını oluştur
        payload = {
            "ResultElementId": f"#{search_type}",
            "ClearFirst": 1 if page == 1 else 0,
            "_spvData": [{
                "ST": search_type,
                "SFL": [
                    {"N": "Page", "V": [page]},
                    {"N": "PageSize", "V": ["10"]},
                    {"N": "SearchQuery", "V": [query]},  # SearchQuery burada!
                    {"N": "EnableHighlighter", "V": [True]}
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
            
            # Network trafiği takibi (sadece ilk sayfa için)
            if page == 1:
                print(f"  🔍 Network: POST {url}")
                print(f"  🔍 Payload: {json.dumps(payload, ensure_ascii=False)}")
            
            response = self.session.post(url, json=payload, headers=headers, timeout=30)
            
            if page == 1:
                print(f"  🔍 Response: {response.status_code} ({len(response.text):,} karakter)")
            
            if response.status_code == 200:
                return response.text
            else:
                print(f"✗ Sayfa {page} hatası: {response.status_code}")
                return None
        except Exception as e:
            print(f"✗ Sayfa {page} hatası: {e}")
            return None
    
    def parse_results(self, html_content: str) -> List[Dict]:
        """HTML sonuçlarından karar bilgilerini çıkar"""
        import sys
        try:
            if not html_content or len(html_content) < 100:
                print(f"  ⚠ Parse: HTML içeriği çok kısa veya boş ({len(html_content) if html_content else 0} karakter)")
                return []
            
        soup = BeautifulSoup(html_content, 'html.parser')
        results = []
        
            # Önce ana selector'ı dene
        items = soup.find_all('div', class_='search-result-item')
            print(f"  🔍 Parse: {len(items)} adet 'search-result-item' bulundu")
            sys.stdout.flush()
            
            # Eğer bulunamazsa alternatif selector'ları dene
            if len(items) == 0:
                # Alternatif 1: 'result' içeren class'lar
                alt_items = soup.find_all('div', class_=lambda x: x and 'result' in x.lower())
                if len(alt_items) > 0:
                    items = alt_items
                else:
                    # Alternatif 2: Tüm div'lerde 'a' tag'i olanlar
                    all_divs = soup.find_all('div')
                    items_with_links = [div for div in all_divs if div.find('a')]
                    if len(items_with_links) > 0:
                        items = items_with_links[:20]  # İlk 20'yi al (çok fazla olabilir)
            
            for idx, item in enumerate(items, 1):
                try:
                    # Link bulma - önce document-link, sonra genel <a>
                link_tag = item.find('a', class_='document-link')
                    if not link_tag:
                        link_tag = item.find('a', class_=lambda x: x and 'link' in str(x).lower())
                    if not link_tag:
                        link_tag = item.find('a', href=True)  # href'i olan herhangi bir <a>
                    
                    if not link_tag:
                        continue
                    
                    # Başlık - önce title attribute, sonra text
                    title = link_tag.get('title', '').strip()
                    if not title:
                        title = link_tag.text.strip()
                    if not title:
                        # İçindeki span veya başka elementlerden al
                        title_elem = link_tag.find(['span', 'strong', 'b', 'h1', 'h2', 'h3', 'h4'])
                        if title_elem:
                            title = title_elem.text.strip()
                    
                    # URL
                    href = link_tag.get('href', '')
                    if not href:
                        continue  # URL yoksa geç
                    full_url = f"{self.base_url}{href}" if href.startswith('/') else href
                    
                    # Doc URI - name attribute veya data attribute
                    doc_uri = link_tag.get('name', '') or link_tag.get('data-uri', '') or link_tag.get('data-doc-uri', '')
                    
                    # Özet metin - önce document-abstract, sonra genel <p>
                    abstract_tags = item.find_all('p', class_='document-abstract')
                    if not abstract_tags:
                        abstract_tags = item.find_all('p', class_=lambda x: x and 'abstract' in str(x).lower())
                    if not abstract_tags:
                        # Tüm <p> tag'lerini dene
                        abstract_tags = item.find_all('p')
                    
                    abstract = ' '.join([p.text.strip() for p in abstract_tags if p.text.strip()])
                    
                    # Favori ID (varsa)
                    fav_icon = item.find('div', class_='document-favorites-search-button')
                    if not fav_icon:
                        fav_icon = item.find(['div', 'button'], class_=lambda x: x and 'favorite' in str(x).lower())
                    fav_id = ''
                    if fav_icon:
                        fav_id = fav_icon.get('data-favid', '') or fav_icon.get('data-id', '')
                    
                    if title:  # En azından başlık olmalı
                    results.append({
                        'title': title,
                        'url': full_url,
                        'doc_uri': doc_uri,
                        'abstract': abstract,
                        'favorite_id': fav_id
                    })
            except Exception as e:
                    print(f"  ⚠ Parse hatası (item {idx}): {e}")
                continue
        
            print(f"  🔍 Parse: {len(results)} sonuç parse edildi")
            sys.stdout.flush()
        return results
        except Exception as e:
            print(f"  ✗ Parse hatası: {e}")
            import traceback
            traceback.print_exc()
            return []
    
    def save_to_json(self, data: List[Dict], filename: str = 'results.json'):
        """JSON olarak kaydet"""
        os.makedirs('archive', exist_ok=True)
        filepath = os.path.join('archive', filename)
        
        with open(filepath, 'w', encoding='utf-8') as f:
            json.dump(data, f, ensure_ascii=False, indent=2)
        print(f"✓ Kaydedildi: {filepath}")
    
    def get_decision_detail(self, url: str) -> Optional[Dict]:
        """Karar detay sayfasını al ve parse et - DocumentUISegmentAll endpoint'ini kullanarak"""
        import sys
        import time
        import re
        from urllib.parse import urlparse, parse_qs
        
        try:
            print(f"  📄 Karar detayı alınıyor: {url[:80]}...")
            sys.stdout.flush()
            
            # Rate limiting
            time.sleep(0.5)
            
            # Playwright ile sayfa yüklenmesini bekle ve DocumentUISegmentAll endpoint'ini yakala
            html_content = None
            ajax_content = None
            captured_requests = []
            captured_responses = []
            document_segment_url = None
            request_verification_token = None
            document_responses = []  # Response'ları saklamak için
            
            if self.context:
                page = self.context.new_page()
                
                # Network trafiğini izle - DocumentUISegmentAll URL'sini ve token'ı yakala
                def handle_request(request):
                    nonlocal document_segment_url, request_verification_token
                    if 'documentuisegmentall' in request.url.lower():
                        document_segment_url = request.url
                        captured_requests.append({
                            'url': request.url,
                            'method': request.method,
                            'headers': dict(request.headers),
                            'post_data': request.post_data
                        })
                        # Request verification token'ı yakala
                        if '__requestverificationtoken' in request.headers:
                            request_verification_token = request.headers['__requestverificationtoken']
                        print(f"  🔍 DocumentUISegmentAll request yakalandı")
                
                def handle_response(response):
                    nonlocal document_responses
                    if 'documentuisegmentall' in response.url.lower():
                        captured_responses.append({
                            'url': response.url,
                            'status': response.status
                        })
                        # Response'u sakla - sayfa yüklendikten sonra içeriğini alacağız
                        document_responses.append(response)
                        print(f"  🔍 DocumentUISegmentAll response yakalandı (status: {response.status})")
                
                page.on("request", handle_request)
                page.on("response", handle_response)
                
                try:
                    page.goto(url, wait_until="networkidle", timeout=30000)
                    # İçerik yüklenmesi için ek bekleme
                    page.wait_for_timeout(3000)  # 3 saniye bekle (AJAX istekleri için)
                    html_content = page.content()
                    
                    # Sayfa içeriğinden veya JavaScript'ten SOPI ve diğer parametreleri çıkar
                    page_soup = BeautifulSoup(html_content, 'html.parser')
                    
                    # Request verification token'ı al
                    if not request_verification_token:
                        token_input = page_soup.find('input', {'name': '__RequestVerificationToken'})
                        if token_input:
                            request_verification_token = token_input.get('value')
                    
                    # URL'den parametreleri çıkar
                    url_match = None
                    doc_uri = url.split('/')[-1] if '/' in url else ''
                    doc_valid_date = ""
                    
                    # URL formatı: .../11-hukuk-dairesi-e-2009-6624-k-2010-12837-t-13-12-2010
                    url_match = re.search(r'/(\d+)-hukuk-dairesi-e-(\d+)-(\d+)-k-(\d+)-(\d+)-t-(\d+)-(\d+)-(\d+)$', url)
                    if not url_match:
                        # Ceza dairesi formatı: .../12-ceza-dairesi-e-2022-736-k-2025-5299-t-16-6-2025
                        url_match = re.search(r'/(\d+)-ceza-dairesi-e-(\d+)-(\d+)-k-(\d+)-(\d+)-t-(\d+)-(\d+)-(\d+)$', url)
                    
                    if url_match:
                        daire = url_match.group(1)
                        esas_yil = url_match.group(2)
                        esas_no = url_match.group(3)
                        karar_yil = url_match.group(4)
                        karar_no = url_match.group(5)
                        tarih_gun = url_match.group(6)
                        tarih_ay = url_match.group(7)
                        tarih_yil = url_match.group(8)
                        doc_valid_date = f"{tarih_gun}.{tarih_ay}.{tarih_yil}"
                    
                    # JavaScript'ten SOPI'yi çıkarmayı dene
                    sopi = None
                    script_tags = page_soup.find_all('script')
                    for script in script_tags:
                        if script.string:
                            # SOPI pattern: YA801D... formatında
                            sopi_match = re.search(r'YA801D\d+K\d+E\d+', script.string)
                            if sopi_match:
                                sopi = sopi_match.group(0)
                                break
                            # Veya değişken olarak: var SOPI = "..."
                            sopi_var_match = re.search(r'(?:var|let|const)\s+SOPI\s*=\s*["\']([^"\']+)["\']', script.string)
                            if sopi_var_match:
                                sopi = sopi_var_match.group(1)
                                break
                    
                    # Eğer SOPI bulunamadıysa, URL'den oluştur
                    if not sopi and url_match:
                        # SOPI formatı: YA801D{YYYYMMDD}K{YYYY}{NO}E{YYYY}{NO}
                        sopi = f"YA801D{tarih_yil}{tarih_ay.zfill(2)}{tarih_gun.zfill(2)}K{karar_yil}{karar_no}E{esas_yil}{esas_no}"
                    
                    # Eğer DocumentUISegmentAll yakalanmadıysa veya içerik alınamadıysa, manuel çağır
                    if not ajax_content:
                        # URL yakalanmadıysa, parametrelerden oluştur
                        if not document_segment_url and sopi and request_verification_token:
                            # DocumentType ve CategoryAddress'i belirle (Yargıtay için)
                            document_type = "CaseLaws"
                            category_address = "IITR.CaseLaw.YARGITAY_TR"
                            document_type_name = "YARGITAY_TR"
                            
                            # DocumentUISegmentAll URL'sini oluştur
                            from urllib.parse import urlencode
                            params = {
                                'SOPI': sopi,
                                'DocumentType': document_type,
                                'CategoryAddress': category_address,
                                'DocumentTypeName': document_type_name,
                                'MaintenanceEditionStatus': '250',
                                'MajorVersion': '1',
                                'ResultElementId': '#UIDocumentContent',
                                'DocumentUri': doc_uri,
                                'DocumentValidFromDate': doc_valid_date,
                                'DocumentValidStartDate': doc_valid_date,
                                'DocumentInUseStartDate': '',
                                'DocumentInUseEndDate': '',
                                'LatestModifierValidStartDate': '',
                                'EditionValidEndDate': '',
                                'EditionValidStartDate': doc_valid_date,
                                'PublishedDateTime': '',
                                'PublicationKey': '',
                                'IsPagePreview': 'False',
                                'IsDocumentPayable': 'True',
                                'IsCompositeRoot': '',
                                'IsLibrary': 'False',
                                'IsShowAllSegmentsForHighlight': 'True',
                                'IsLogin': 'True'
                            }
                            document_segment_url = f"{self.base_url}/Document/DocumentUISegmentAll/?{urlencode(params)}"
                        
                        # DocumentUISegmentAll endpoint'ini manuel çağır
                        if document_segment_url and request_verification_token:
                            headers = {
                                'Accept': 'text/html, */*; q=0.01',
                                'Content-Type': 'application/json; charset=utf-8',
                                'X-Requested-With': 'XMLHttpRequest',
                                'Referer': url,
                                '__requestverificationtoken': request_verification_token,
                                'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36'
                            }
                            
                            # Cookie'leri session'dan al ve endpoint'i çağır
                            try:
                                response = self.session.get(document_segment_url, headers=headers, timeout=30)
                                if response.status_code == 200:
                                    ajax_content = response.text
                                    print(f"  ✓ DocumentUISegmentAll manuel çağrıldı ({len(ajax_content):,} karakter)")
                                else:
                                    print(f"  ⚠ DocumentUISegmentAll çağrısı başarısız: {response.status_code}")
                            except Exception as e:
                                print(f"  ⚠ DocumentUISegmentAll çağrı hatası: {e}")
                    
                    # Eğer hala içerik yoksa, yakalanan response'lardan tekrar dene
                    if not ajax_content and document_responses:
                        for resp in document_responses:
                            try:
                                if 'documentuisegmentall' in resp.url.lower():
                                    ajax_content = resp.text()
                                    print(f"  ✓ DocumentUISegmentAll içeriği sonradan alındı ({len(ajax_content):,} karakter)")
                                    break
                            except Exception as e:
                                continue
                    
                    page.close()
                except Exception as e:
                    print(f"  ⚠ Playwright hatası: {e}")
                    if not page.is_closed():
                        page.close()
                    return None
            else:
                # Normal HTTP isteği (içerik yüklenmemiş olabilir)
                print(f"  🔍 Network: GET {url}")
                response = self.session.get(url, timeout=30)
                print(f"  🔍 Response: {response.status_code} ({len(response.text):,} karakter)")
                if response.status_code != 200:
                    print(f"  ✗ Karar detayı alınamadı: {response.status_code}")
                    return None
                html_content = response.text
            
            # HTML içeriğini parse et
            page_soup = BeautifulSoup(html_content, 'html.parser') if html_content else None
            
            # Karar başlığı - ana sayfadan veya URL'den
            title_text = ""
            
            # Önce URL'den başlık çıkarmayı dene (en güvenilir)
            # URL formatı: .../9-hukuk-dairesi-e-2015-7846-k-2017-1980-t-16-2-2017
            url_match = re.search(r'/([^/]+)$', url)
            if url_match:
                url_part = url_match.group(1)
                # Pattern: "9-hukuk-dairesi-e-2015-7846-k-2017-1980-t-16-2-2017"
                # Çıkar: "9. HD., E. 2015/7846 K. 2017/1980 T. 16.2.2017"
                pattern = re.search(r'^(\d+)-hukuk-dairesi-e-(\d+)-(\d+)-k-(\d+)-(\d+)-t-(\d+)-(\d+)-(\d+)$', url_part)
                if pattern:
                    title_text = f"{pattern.group(1)}. HD., E. {pattern.group(2)}/{pattern.group(3)} K. {pattern.group(4)}/{pattern.group(5)} T. {pattern.group(6)}.{pattern.group(7)}.{pattern.group(8)}"
                else:
                    # Danıştay formatı: "e-2015-5095-k-2021-11915-t-01-11-2021"
                    pattern = re.search(r'^e-(\d+)-(\d+)-k-(\d+)-(\d+)-t-(\d+)-(\d+)-(\d+)$', url_part)
                    if pattern:
                        title_text = f"D., E. {pattern.group(1)}/{pattern.group(2)} K. {pattern.group(3)}/{pattern.group(4)} T. {pattern.group(5)}.{pattern.group(6)}.{pattern.group(7)}"
                    else:
                        # BAM formatı: "izmir-bam23-hd-e-2024-3426-k-2025-1209-t-27-06-2025"
                        pattern = re.search(r'(\d+)-hd-e-(\d+)-(\d+)-k-(\d+)-(\d+)-t-(\d+)-(\d+)-(\d+)$', url_part)
                        if pattern:
                            title_text = f"BAM, {pattern.group(1)}. HD., E. {pattern.group(2)}/{pattern.group(3)} K. {pattern.group(4)}/{pattern.group(5)} T. {pattern.group(6)}.{pattern.group(7)}.{pattern.group(8)}"
            
            # Eğer URL'den çıkarılamadıysa, sayfa içeriğinden al
            if not title_text and page_soup:
                # Önce h1'i kontrol et
                h1 = page_soup.find('h1')
                if h1:
                    title_text = h1.text.strip()
                else:
                    # Title tag'ini kontrol et
                    title_tag = page_soup.find('title')
                    if title_tag:
                        title_text = title_tag.text.strip()
                        # Title'dan gereksiz kısımları temizle (örn: " - LEXPERA")
                        if ' - ' in title_text:
                            title_text = title_text.split(' - ')[0].strip()
                        if ' | ' in title_text:
                            title_text = title_text.split(' | ')[0].strip()
            
            # Karar içeriği - önce AJAX içeriğini kullan, yoksa sayfa içeriğinden parse et
            content = ""
            
            # AJAX içeriği varsa onu kullan (daha temiz ve tam içerik)
            if ajax_content:
                try:
                    # Önce JSON olup olmadığını kontrol et
                    import json as json_lib
                    try:
                        ajax_json = json_lib.loads(ajax_content)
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
                    except (json_lib.JSONDecodeError, ValueError):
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
                            print(f"  ✓ AJAX içeriği parse edildi (document-content-wrapper, {len(content):,} karakter)")
                        else:
                            # Paragraf yoksa tüm metni al
                            content = content_wrapper.get_text(separator='\n', strip=True)
                            print(f"  ✓ AJAX içeriği parse edildi (tüm metin, {len(content):,} karakter)")
                    else:
                        # document-content-wrapper yoksa tüm HTML'i parse et
                        content = ajax_soup.get_text(separator='\n', strip=True)
                        print(f"  ✓ AJAX içeriği parse edildi (HTML parse, {len(content):,} karakter)")
                except Exception as e:
                    # AJAX içeriği düz metin olabilir
                    content = ajax_content.strip()
                    print(f"  ✓ AJAX içeriği kullanıldı (düz metin, {len(content):,} karakter)")
            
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
                print(f"  ✓ HTML içeriği kullanıldı ({len(content):,} karakter)")
            
            # Karar bilgileri (tarih, dava no, vb.) - URL'den veya sayfa içeriğinden
            metadata = {}
            
            # URL'den metadata çıkar (en güvenilir)
            url_match = re.search(r'/([^/]+)$', url)
            if url_match:
                url_part = url_match.group(1)
                # Yargıtay formatı: "9-hukuk-dairesi-e-2015-7846-k-2017-1980-t-16-2-2017"
                pattern = re.search(r'^(\d+)-hukuk-dairesi-e-(\d+)-(\d+)-k-(\d+)-(\d+)-t-(\d+)-(\d+)-(\d+)$', url_part)
                if pattern:
                    metadata['case_info'] = f"E. {pattern.group(2)}/{pattern.group(3)} K. {pattern.group(4)}/{pattern.group(5)}"
                    metadata['date_info'] = f"T. {pattern.group(6)}.{pattern.group(7)}.{pattern.group(8)}"
                else:
                    # Danıştay formatı: "e-2015-5095-k-2021-11915-t-01-11-2021"
                    pattern = re.search(r'^e-(\d+)-(\d+)-k-(\d+)-(\d+)-t-(\d+)-(\d+)-(\d+)$', url_part)
                    if pattern:
                        metadata['case_info'] = f"E. {pattern.group(1)}/{pattern.group(2)} K. {pattern.group(3)}/{pattern.group(4)}"
                        metadata['date_info'] = f"T. {pattern.group(5)}.{pattern.group(6)}.{pattern.group(7)}"
                    else:
                        # BAM formatı: "izmir-bam23-hd-e-2024-3426-k-2025-1209-t-27-06-2025"
                        pattern = re.search(r'(\d+)-hd-e-(\d+)-(\d+)-k-(\d+)-(\d+)-t-(\d+)-(\d+)-(\d+)$', url_part)
                        if pattern:
                            metadata['case_info'] = f"E. {pattern.group(2)}/{pattern.group(3)} K. {pattern.group(4)}/{pattern.group(5)}"
                            metadata['date_info'] = f"T. {pattern.group(6)}.{pattern.group(7)}.{pattern.group(8)}"
            
            # Eğer URL'den çıkarılamadıysa, sayfa içeriğinden dene
            if not metadata and page_soup:
                # Tarih bilgisi
                date_patterns = page_soup.find_all(string=lambda text: text and any(
                    keyword in text.lower() for keyword in ['tarih', 'date', 'karar tarihi', 't.']
                ))
                if date_patterns:
                    for pattern in date_patterns[:5]:  # İlk 5'ini kontrol et
                        parent = pattern.parent
                        if parent:
                            date_text = parent.get_text(strip=True)
                            # Tarih formatı kontrolü (örn: "T. 16.2.2017" veya "Karar tarihi: 16.02.2017")
                            if any(char.isdigit() for char in date_text):
                                metadata['date_info'] = date_text
                                break
                
                # Dava numarası (Esas No, Karar No, vb.)
                if 'case_info' not in metadata:
                    case_patterns = page_soup.find_all(string=lambda text: text and any(
                        keyword in text.lower() for keyword in ['esas', 'karar no', 'case', 'e.', 'k.']
                    ))
                    if case_patterns:
                        for pattern in case_patterns[:5]:
                            parent = pattern.parent
                            if parent:
                                case_text = parent.get_text(strip=True)
                                # Dava numarası formatı kontrolü (örn: "E. 2015/7846" veya "Esas No: 2015/7846")
                                if any(char.isdigit() for char in case_text):
                                    metadata['case_info'] = case_text
                                    break
            
            # HTML uzunluğu
            html_length = len(html_content) if html_content else 0
            
            # Network trafiğini kaydet
            if captured_requests or captured_responses:
                doc_uri = url.split('/')[-1] if '/' in url else 'unknown'
                network_log = {
                    'url': url,
                    'requests': captured_requests,
                    'responses': captured_responses,
                    'ajax_content_length': len(ajax_content) if ajax_content else 0
                }
                network_log_file = os.path.join('archive', f'network_{doc_uri}.json')
                os.makedirs('archive', exist_ok=True)
                with open(network_log_file, 'w', encoding='utf-8') as f:
                    json.dump(network_log, f, indent=2, ensure_ascii=False)
                print(f"  🔍 Network trafiği kaydedildi: {network_log_file}")
            
            # Sadece temel bilgileri döndür (network bilgileri ayrı dosyada)
            return {
                'title': title_text,
                'url': url,
                'content': content,
                'metadata': metadata
            }
            
        except Exception as e:
            print(f"  ✗ Karar detayı hatası: {e}")
            import traceback
            traceback.print_exc()
            return None
    
    def monitor_network_manual(self):
        """Manuel olarak açılan sayfadaki network trafiğini izle ve kaydet"""
        import sys
        import json
        import os
        
        if not self.context:
            print("  ✗ Browser context bulunamadı!")
            return
        
        print("\n" + "=" * 50)
        print("🔍 Network İzleme Modu")
        print("=" * 50)
        print("📝 İki seçenek:")
        print("   1. Yeni bir sekme açılacak, orada karar sayfasını açın")
        print("   2. Mevcut sekmelerdeki trafiği dinleyin")
        print("   İzlemeyi durdurmak için Enter'a basın...")
        print("-" * 50)
        sys.stdout.flush()
        
        # Tüm network trafiğini yakala
        all_requests = []
        all_responses = []
        response_contents = {}  # URL -> content mapping
        
        def handle_request(request):
            all_requests.append({
                'url': request.url,
                'method': request.method,
                'headers': dict(request.headers),
                'post_data': request.post_data
            })
            print(f"  🔍 Request: {request.method} {request.url[:100]}")
            sys.stdout.flush()
        
        def handle_response(response):
            try:
                url = response.url
                all_responses.append({
                    'url': url,
                    'status': response.status,
                    'headers': dict(response.headers)
                })
                
                # Document ile ilgili response'ları yakala ve içeriğini kaydet
                if 'Document' in url or 'document' in url.lower():
                    try:
                        # Response'un tamamlanmasını bekle
                        response.finished()
                        content = response.text()
                        response_contents[url] = {
                            'content': content,
                            'length': len(content),
                            'status': response.status
                        }
                        print(f"  ✓ Response yakalandı: {response.status} {url[:80]} ({len(content):,} karakter)")
                        sys.stdout.flush()
                    except Exception as e:
                        print(f"  ⚠ Response içeriği alınamadı ({url[:60]}): {e}")
                        response_contents[url] = {
                            'error': str(e),
                            'status': response.status,
                            'url': url
                        }
            except Exception as e:
                print(f"  ⚠ Response handler hatası: {e}")
                pass
        
        # Mevcut tüm sayfaları dinle
        pages_to_monitor = []
        for existing_page in self.context.pages:
            if not existing_page.is_closed():
                existing_page.on("request", handle_request)
                existing_page.on("response", handle_response)
                pages_to_monitor.append(existing_page)
                print(f"  ✓ Mevcut sayfa dinleniyor: {existing_page.url[:80] if existing_page.url else 'Yeni sekme'}")
        
        # Yeni bir sayfa da aç (kullanıcı orada da açabilir)
        new_page = self.context.new_page()
        new_page.on("request", handle_request)
        new_page.on("response", handle_response)
        pages_to_monitor.append(new_page)
        print(f"  ✓ Yeni sayfa açıldı ve dinleniyor")
        sys.stdout.flush()
        
        # Kullanıcıdan input bekle
        try:
            input("\n   [Karar sayfasını açtıktan sonra Enter'a basın]")
        except KeyboardInterrupt:
            print("\n  ⚠ İzleme durduruldu")
        
        # Biraz daha bekle (son response'lar için)
        import time
        print("\n  ⏳ Son response'lar bekleniyor (5 saniye)...")
        time.sleep(5)
        
        # Tüm response'ları tekrar kontrol et (sayfa kapanmadan önce)
        print(f"  🔍 {len(all_responses)} response yakalandı, içerik kontrol ediliyor...")
        for resp_info in all_responses:
            url = resp_info['url']
            if 'Document' in url or 'document' in url.lower():
                if url not in response_contents:
                    # Response'u tekrar dene
                    try:
                        # Tüm sayfalarda bu URL'yi ara
                        for page in pages_to_monitor:
                            if not page.is_closed():
                                try:
                                    # Response'u sayfadan al
                                    for response in page.request.response if hasattr(page, 'request') else []:
                                        if response.url == url:
                                            content = response.text()
                                            response_contents[url] = {
                                                'content': content,
                                                'length': len(content),
                                                'status': response.status
                                            }
                                            print(f"  ✓ Response içeriği sonradan yakalandı: {url[:80]} ({len(content):,} karakter)")
                                            break
                                except:
                                    pass
                    except Exception as e:
                        print(f"  ⚠ Response içeriği alınamadı ({url[:60]}): {e}")
        
        # Network trafiğini kaydet
        network_log = {
            'requests': all_requests,
            'responses': all_responses,
            'response_contents': response_contents,
            'summary': {
                'total_requests': len(all_requests),
                'total_responses': len(all_responses),
                'document_responses': len([r for r in all_responses if 'Document' in r['url'] or 'document' in r['url'].lower()]),
                'response_contents_count': len(response_contents)
            }
        }
        
        os.makedirs('archive', exist_ok=True)
        network_file = os.path.join('archive', 'network_manual_monitoring.json')
        with open(network_file, 'w', encoding='utf-8') as f:
            json.dump(network_log, f, ensure_ascii=False, indent=2)
        
        print(f"\n✅ Network trafiği kaydedildi: {network_file}")
        print(f"📊 Özet:")
        print(f"   - Toplam Request: {len(all_requests)}")
        print(f"   - Toplam Response: {len(all_responses)}")
        print(f"   - Document Response: {network_log['summary']['document_responses']}")
        print(f"   - İçerik yakalanan Response: {len(response_contents)}")
        sys.stdout.flush()
        
        # Document response'larını özetle
        print(f"\n📄 Document Response'ları:")
        for url, content_data in response_contents.items():
            if 'content' in content_data:
                print(f"   - {url[:80]}")
                print(f"     Uzunluk: {content_data['length']:,} karakter")
                print(f"     Status: {content_data['status']}")
        
        # Sadece yeni açılan sayfayı kapat (mevcut sayfaları açık bırak)
        if new_page and not new_page.is_closed():
            new_page.close()
    
    def cleanup(self):
        """Playwright ve context'i temizle"""
        try:
            if self.context:
                # Tüm sayfaları kapat
                for page in self.context.pages:
                    if not page.is_closed():
                        page.close()
                # Context'i kapat
                self.context.close()
            if self.playwright:
                # Playwright'ı durdur
                self.playwright.stop()
        except Exception as e:
            pass  # Hata olsa bile devam et


def main():
    import sys
    try:
        print("\n" + "=" * 50)
        print("LEXPERA İçtihat Arama ve Arşivleme")
        print("=" * 50)
        print("🚀 Script başlatılıyor...")
        sys.stdout.flush()
        
        scraper = LexperaScraper()
        
        # Cookie'leri tarayıcı profilinden al (bir kez giriş yap, sonra otomatik)
        print("\n🍪 Cookie'ler alınıyor...")
        sys.stdout.flush()
        
        if not scraper.get_cookies_from_browser():
            print("✗ Cookie'ler alınamadı. Çıkılıyor...")
            sys.stdout.flush()
            return
        
        print("\n✅ Cookie'ler başarıyla alındı!")
        sys.stdout.flush()
        
        # Döngü - birden fazla arama yapabilmek için
        while True:
        # Arama
            print("\n" + "=" * 50)
            print("🔍 Arama yapmak için bir kelime girin")
            print("   (Network izleme için 'network' yazın)")
            print("   (Çıkmak için 'çık' veya 'exit' yazın)")
            print("-" * 50)
            sys.stdout.flush()
            query = input("\n🔍 Arama kelimesi: ").strip()
            
            # Çıkış kontrolü
            if query.lower() in ['çık', 'exit', 'quit', 'q']:
                print("\n👋 Çıkılıyor...")
                sys.stdout.flush()
                break
            
            # Network monitoring modu
            if query.lower() == 'network':
                scraper.monitor_network_manual()
                continue
            
            if not query:
                print("⚠ Lütfen bir arama kelimesi girin!")
                continue
            
            print(f"\n📝 Arama kelimesi: '{query}'")
        sys.stdout.flush()
        
        # Sonuç sayıları
            print(f"\n🔍 Arama başlatılıyor: '{query}'...")
            sys.stdout.flush()
        counters = scraper.search(query)
        sys.stdout.flush()
        
        if counters:
                print(f"\n✅ Arama başarılı! Sonuç sayıları alındı.")
            sys.stdout.flush()
                
                # İçtihat sonuç sayısı
                case_law_count = counters.get('CaseLaw', {}).get('Hits', 0)
                
                # Sabit 10 sonuç al
                max_results = 10
                print(f"\n📊 İçtihat sonuç sayısı: {case_law_count:,}")
                print(f"📥 İlk {max_results} sonuç alınacak")
                sys.stdout.flush()
                
                # Sonuçları al (1 sayfa = 10 sonuç)
                print(f"\n📥 İlk sayfa alınıyor ({max_results} sonuç)...")
                sys.stdout.flush()
                
                html = scraper.get_search_results(query, search_type="CaseLaw", page=1)
                if html:
                    results = scraper.parse_results(html)
                    results = results[:max_results]  # Maksimum 10 sonuç
                    print(f"✓ {len(results)} sonuç parse edildi")
                    sys.stdout.flush()
                else:
                    results = []
                
                if results:
                    # JSON kaydet
                    scraper.save_to_json(results, f'search_{query}_results.json')
                    
                    # İlk 5 sonucu göster
                    print("\n📋 İlk 5 sonuç:")
                    print("-" * 50)
                    for i, r in enumerate(results[:5], 1):
                        print(f"\n{i}. {r['title']}")
                        print(f"   URL: {r['url']}")
                        if r['abstract']:
                            print(f"   Özet: {r['abstract'][:150]}...")
                    
                    print(f"\n✅ Toplam {len(results):,} sonuç kaydedildi!")
                    print(f"📊 Toplam sorgu sayısı (API'den gelen): {case_law_count:,}")
                    
                    # İlk 5 kararı tek tek JSON olarak indir (test için)
                    download_count = min(5, len(results))
                    print(f"\n📥 İlk {download_count} karar detayı indiriliyor (test için)...")
                    sys.stdout.flush()
                    for idx, result in enumerate(results[:download_count], 1):
                        print(f"\n[{idx}/{download_count}] {result['title'][:60]}...")
                        decision_detail = scraper.get_decision_detail(result['url'])
                        if decision_detail:
                            # Karar detayını JSON olarak kaydet
                            doc_uri = result.get('doc_uri', 'unknown')
                            detail_filename = f'decision_{doc_uri}.json'
                            scraper.save_to_json([decision_detail], detail_filename)
                            print(f"  ✓ Kaydedildi: {detail_filename}")
                        else:
                            print(f"  ✗ Karar detayı alınamadı")
                        sys.stdout.flush()
                    
                    print(f"\n✅ İlk {download_count} karar detayı indirildi!")
                    sys.stdout.flush()
                else:
                    print("⚠ Sonuç bulunamadı")
                    sys.stdout.flush()
            else:
                print("✗ Arama yapılamadı")
                sys.stdout.flush()
            
            # Her aramadan sonra ayırıcı
            print("\n" + "-" * 50)
            sys.stdout.flush()
        
        # Cleanup - script bitmeden önce temizle (sadece çıkışta)
        print("\n🔚 Script tamamlandı. Tarayıcı kapatılıyor...")
        sys.stdout.flush()
        try:
            scraper.cleanup()
        except:
            pass
    except KeyboardInterrupt:
        print("\n⚠ İptal edildi")
        sys.stdout.flush()
    except Exception as e:
        print(f"\n✗ Beklenmeyen hata: {e}")
        import traceback
        traceback.print_exc()
        sys.stdout.flush()


if __name__ == "__main__":
    main()

