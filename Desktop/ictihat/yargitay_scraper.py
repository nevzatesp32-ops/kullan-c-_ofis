"""
Yargıtay Scraper - Web Scraping İşlemleri Modülü
Arama, karar detay çekme, parsing işlemleri
"""
import requests
import json
import time
import threading
from typing import Dict, List, Optional, Tuple
try:
    import brotli
    BROTLI_AVAILABLE = True
except ImportError:
    BROTLI_AVAILABLE = False


class YargitayScraper:
    def __init__(self, base_url: str, print_lock: threading.Lock):
        self.base_url = base_url
        self.print_lock = print_lock
        
        # Session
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
        
        # Headers
        self.session.headers.update({
            'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/142.0.0.0 Safari/537.36',
            'Accept': 'text/html,application/json, */*',
            'Accept-Language': 'tr-TR,tr;q=0.9,en-US;q=0.8,en;q=0.7',
            'Accept-Encoding': 'gzip, deflate, br',
            'Content-Type': 'application/json; charset=UTF-8',
            'Origin': self.base_url,
            'Referer': f'{self.base_url}/',
            'X-Requested-With': 'XMLHttpRequest',
            'sec-ch-ua': '"Chromium";v="142", "Google Chrome";v="142", "Not_A Brand";v="99"',
            'sec-ch-ua-mobile': '?0',
            'sec-ch-ua-platform': '"Windows"',
            'sec-fetch-dest': 'empty',
            'sec-fetch-mode': 'cors',
            'sec-fetch-site': 'same-origin'
        })
        
        # İlk cookie almak için ana sayfaya istek gönder
        try:
            initial_response = self.session.get(f"{self.base_url}/", timeout=10)
            if initial_response.status_code == 200:
                pass  # Cookie alındı
        except Exception:
            pass  # Hata olsa da devam et
        
        # Captcha tracking
        self.captcha_count = 0
        self.last_captcha_time = 0
    
    def reset_session(self):
        """Session'ı yeniden başlat ve yeni cookie al"""
        import sys
        try:
            with self.print_lock:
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
                'Accept-Encoding': 'gzip, deflate, br',
                'Content-Type': 'application/json; charset=UTF-8',
                'Origin': self.base_url,
                'Referer': f'{self.base_url}/',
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
                with self.print_lock:
                    print("   ✓ Yeni cookie alındı")
                    sys.stdout.flush()
                return True
            else:
                with self.print_lock:
                    print(f"   ⚠ Yeni cookie alma uyarısı: {initial_response.status_code}")
                    sys.stdout.flush()
                return False
        except Exception as e:
            with self.print_lock:
                print(f"   ⚠ Session yeniden başlatma hatası: {e}")
                sys.stdout.flush()
            return False
    
    def search(self, query: str) -> Optional[Dict]:
        """Arama yap ve sonuç sayısını al"""
        print(f"🔍 Arama yapılıyor: '{query}'...")
        
        json_response = self.get_search_results(query, page=1, page_size=1)
        
        if not json_response:
            return None
        
        if 'data' in json_response:
            data = json_response.get('data', {})
            if data is None:
                return None
            
            records_total = data.get('recordsTotal', 0)
            records_filtered = data.get('recordsFiltered', 0)
            
            print(f"\n📊 Arama Sonuçları ('{query}'):")
            print(f"  - Toplam Karar: {records_total:,}")
            print(f"  - Filtrelenmiş: {records_filtered:,}")
            
            return {
                'total': records_total,
                'filtered': records_filtered,
                'query': query
            }
        
        return None
    
    def get_search_results(self, query: str, page: int = 1, page_size: int = 10, retry_count: int = 0) -> Optional[Dict]:
        """Arama sonuçlarını al"""
        url = f"{self.base_url}/aramalist"
        payload = {
            "data": {
                "aranan": query,
                "arananKelime": query,
                "pageSize": page_size,
                "pageNumber": page
            }
        }
        
        timeout = min(30 + (retry_count * 30), 120)
        
        try:
            response = self.session.post(url, json=payload, timeout=timeout)
            
            # Brotli decode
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
                if not response_text or response_text.strip() == '':
                    return None
                
                try:
                    json_data = json.loads(response_text)
                    return json_data
                except json.JSONDecodeError as json_err:
                    print(f"✗ JSON parse hatası: {json_err}")
                    return None
            else:
                print(f"✗ Sonuç alma hatası: {response.status_code}")
                return None
                
        except requests.exceptions.Timeout:
            if retry_count < 3:
                print(f"  ⚠ Timeout - tekrar deneniyor...")
                time.sleep(2)
                return self.get_search_results(query, page, page_size, retry_count + 1)
            return None
        except Exception as e:
            print(f"✗ Sonuç alma hatası: {e}")
            return None
    
    def parse_results(self, json_response: Dict) -> Tuple[List[Dict], int, int]:
        """Arama sonuçlarını parse et"""
        results = []
        
        try:
            if not json_response or 'data' not in json_response:
                return [], 0, 0
            
            data = json_response.get('data', {})
            if data is None:
                return [], 0, 0
            
            items = data.get('data', [])
            
            for item in items:
                try:
                    karar_id = item.get('id', '')
                    daire = item.get('daire', '')
                    esas_no = item.get('esasNo', '')
                    karar_no = item.get('kararNo', '')
                    karar_tarihi = item.get('kararTarihi', '')
                    durum = item.get('durum', '')
                    
                    title = f"{daire} - E. {esas_no} K. {karar_no} T. {karar_tarihi}"
                    url = f"{self.base_url}/getDokuman?id={karar_id}"
                    
                    results.append({
                        'id': karar_id,
                        'title': title,
                        'url': url,
                        'url_full': url,
                        'daire': daire,
                        'esasNo': esas_no,
                        'kararNo': karar_no,
                        'kararTarihi': karar_tarihi,
                        'durum': durum,
                        'abstract': f"Esas: {esas_no}, Karar: {karar_no}, Tarih: {karar_tarihi}"
                    })
                except Exception as e:
                    continue
            
            records_total = data.get('recordsTotal', 0)
            records_filtered = data.get('recordsFiltered', 0)
            
            return results, records_total, records_filtered
            
        except Exception as e:
            print(f"✗ Parse hatası: {e}")
            return [], 0, 0
    
    def get_decision_detail(self, url: str, retry_count: int = 0) -> Optional[Dict]:
        """Karar detayını al"""
        try:
            karar_id = url
            if 'id=' in url:
                karar_id = url.split('id=')[-1].split('&')[0]
            elif '/' in url:
                karar_id = url.rstrip('/').split('/')[-1]
            
            detail_url = f"{self.base_url}/getDokuman"
            params = {'id': karar_id}
            
            response = self.session.get(detail_url, params=params, timeout=60)
            
            # Brotli decode
            content_encoding = response.headers.get('Content-Encoding', '').lower()
            if content_encoding == 'br' and BROTLI_AVAILABLE:
                try:
                    response_text = brotli.decompress(response.content).decode('utf-8')
                except:
                    response_text = response.text
            else:
                response_text = response.text
            
            if response.status_code == 200:
                if not response_text or response_text.strip() == '':
                    return None
                
                try:
                    json_data = json.loads(response_text)
                    
                    # Response formatı: {"data": "<html>...</html>", "metadata": {...}}
                    # veya {"dokuman": {"kararMetni": "...", ...}, ...}
                    
                    # Önce HTML formatını kontrol et
                    html_content = json_data.get('data', '')
                    if html_content:
                        # HTML formatı - metadata'yı al
                        metadata = json_data.get('metadata', {})
                        return {
                            'data': html_content,
                            'metadata': metadata
                        }
                    
                    # JSON formatını kontrol et
                    karar_metni = json_data.get('dokuman', {}).get('kararMetni', '')
                    if karar_metni:
                        dokuman = json_data.get('dokuman', {})
                        metadata = {
                            'daire': dokuman.get('daire', ''),
                            'esasNo': dokuman.get('esasNo', ''),
                            'kararNo': dokuman.get('kararNo', ''),
                            'kararTarihi': dokuman.get('kararTarihi', ''),
                            'durum': dokuman.get('durum', '')
                        }
                        return {
                            'content': karar_metni,
                            'metadata': metadata,
                            'legislation': []
                        }
                    
                    return None
                    
                except json.JSONDecodeError:
                    return None
            else:
                return None
                
        except Exception as e:
            return None

