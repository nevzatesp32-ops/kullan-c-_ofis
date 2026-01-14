"""
Mevzuat İndirme Scripti - SQLite Versiyonu
- Mevzuat türlerini listeler ve kullanıcının seçim yapmasını sağlar
- Seçilen mevzuat türüne göre kanunları SQLite veritabanına kaydeder
"""
import requests
import json
import os
import sqlite3
import time
import threading
from typing import List, Dict, Optional, Tuple
from pathlib import Path
import sys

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


class MevzuatScraperSQLite:
    def __init__(self):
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
            pool_connections=20,
            pool_maxsize=20,
            max_retries=3,
            pool_block=False
        )
        self.session.mount('http://', adapter)
        self.session.mount('https://', adapter)
        
        # İndirilen dosyaların kayıt yeri
        self.base_dir = r'C:\Users\HP\Desktop\adalet'
        self.db_base_path = os.path.join(self.base_dir, 'Mevzuat')
        
        # DB bağlantıları cache (thread-safe)
        self.db_connections = {}
        self.db_locks = {}
        
        print("   [DEBUG] Session headers ayarlanıyor...")
        sys.stdout.flush()
        # Session headers - bedesten.adalet.gov.tr için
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
        
        # Klasörleri oluştur
        os.makedirs(self.base_dir, exist_ok=True)
        os.makedirs(self.db_base_path, exist_ok=True)
        
        print(f"   [DEBUG] Veritabanı klasörü: {self.db_base_path}")
        sys.stdout.flush()
        
        # İlk istekte JSESSIONID cookie'si otomatik alınır
        # Ana sayfaya bir istek göndererek cookie alalım (adalet.py'deki gibi)
        try:
            print("   🔄 İlk istek gönderiliyor (cookie almak için)...")
            sys.stdout.flush()
            initial_response = self.session.get(f"{self.base_url}/", timeout=30)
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
    
    def reset_session(self):
        """Session'ı yeniden başlat (yeni cookie al)"""
        try:
            import sys
            with self.print_lock:
                print("   🔄 Session yeniden başlatılıyor (cookie temizleniyor)...")
                sys.stdout.flush()
            
            # Session'ı temizle
            self.session.close()
            self.session = requests.Session()
            
            # Adapter'ı tekrar mount et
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
            
            # Yeni cookie almak için ana sayfaya istek gönder (adalet.py'deki gibi)
            initial_response = self.session.get(f"{self.base_url}/", timeout=30)
            # 200 (OK) veya 404 (Not Found) durumlarında cookie alınabilir
            if initial_response.status_code == 200:
                with self.print_lock:
                    print("   ✓ Yeni cookie alındı")
                    sys.stdout.flush()
                return True
            elif initial_response.status_code == 404:
                # 404 durumunda da cookie alınmış olabilir, devam et
                with self.print_lock:
                    print("   ✓ Yeni cookie alındı (404 yanıtı normal)")
                    sys.stdout.flush()
                return True
            else:
                # Diğer durumlar için de cookie alınmış olabilir
                return True
        except Exception as e:
            with self.print_lock:
                print(f"   ⚠ Session yeniden başlatma hatası: {e}")
                sys.stdout.flush()
            return False
    
    def get_mevzuat_types(self, retry_count: int = 0) -> Optional[List[Dict]]:
        """Mevzuat türlerini al"""
        url = f"{self.base_url}/mevzuat/mevzuatTypes"
        
        payload = {
            "applicationName": "UyapMevzuat"
        }
        
        timeout = 30
        
        try:
            # Debug: URL ve payload'ı göster
            with self.print_lock:
                print(f"  🔍 Debug: URL: {url}")
                print(f"  🔍 Debug: Payload: {json.dumps(payload, indent=2, ensure_ascii=False)}")
                sys.stdout.flush()
            
            # Mevzuat için özel headers
            headers = {
                "adaletapplicationname": "UyapMevzuat",
                "origin": "https://mevzuat.adalet.gov.tr",
                "referer": "https://mevzuat.adalet.gov.tr/",
                "content-type": "application/json; charset=utf-8"
            }
            
            # Session otomatik olarak JSESSIONID cookie'sini gönderir
            # Debug: Request headers ve cookies
            with self.print_lock:
                print(f"  🔍 Debug: Request URL: {url}")
                print(f"  🔍 Debug: Request Headers: {dict(self.session.headers)}")
                print(f"  🔍 Debug: Session Cookies: {dict(self.session.cookies)}")
                sys.stdout.flush()
            
            response = self.session.post(url, json=payload, headers=headers, timeout=timeout)
            
            # Debug: Response status
            with self.print_lock:
                print(f"  🔍 Debug: Status Code: {response.status_code}")
                print(f"  🔍 Debug: Response Cookies: {dict(response.cookies)}")
                sys.stdout.flush()
            
            # Response içeriğini kontrol et
            # Brotli encoding kontrolü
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
                    print(f"✗ Mevzuat türleri response boş!")
                    return None
                
                try:
                    json_data = json.loads(response_text)
                    
                    if json_data is None:
                        print(f"  ⚠ Mevzuat türleri JSON parse sonucu None döndü")
                        return None
                    
                    # Hata kontrolleri
                    metadata = json_data.get('metadata', {})
                    fmt_type = metadata.get('FMTY', '')
                    fmte = metadata.get('FMTE', '')
                    fmc = metadata.get('FMC', '')
                    
                    if fmt_type == 'ERROR':
                        print(f"  ✗ Mevzuat türleri sunucu hatası: {fmc}")
                        print(f"   Hata mesajı: {fmte}")
                        return None
                    
                    # Başarılı yanıt
                    data = json_data.get('data', [])
                    if isinstance(data, list) and len(data) > 0:
                        with self.print_lock:
                            print(f"  ✓ Mevzuat türleri başarıyla alındı! ({len(data)} tür)")
                            sys.stdout.flush()
                        return data
                    else:
                        print(f"  ⚠ Mevzuat türleri data formatı beklenmedik veya boş: {type(data)}")
                        return None
                        
                except json.JSONDecodeError as json_err:
                    print(f"✗ Mevzuat türleri JSON parse hatası: {json_err}")
                    print(f"   Response text (ilk 1000 karakter): {response_text[:1000]}")
                    return None
            elif response.status_code == 404:
                print(f"  ⚠ Endpoint bulunamadı (404): {url}")
                print(f"  🔍 Debug: Response text (ilk 500 karakter): {response_text[:500]}")
                # Retry yap
                if retry_count < 2:
                    wait_time = (retry_count + 1) * 5
                    print(f"  ⏸️  {wait_time} saniye bekleniyor, tekrar deneniyor... ({retry_count + 1}/2)")
                    time.sleep(wait_time)
                    self.reset_session()
                    return self.get_mevzuat_types(retry_count=retry_count + 1)
                return None
            elif response.status_code >= 500:
                if retry_count < 3:
                    wait_time = (retry_count + 1) * 10
                    print(f"  ⚠ Mevzuat türleri sunucu hatası ({response.status_code}) - {wait_time} saniye bekleniyor, tekrar deneniyor... ({retry_count + 1}/3)")
                    time.sleep(wait_time)
                    self.reset_session()
                    return self.get_mevzuat_types(retry_count=retry_count + 1)
                else:
                    print(f"  ✗ Mevzuat türleri sunucu hatası ({response.status_code}) - Max retry sayısına ulaşıldı")
                    return None
            else:
                print(f"✗ Mevzuat türleri alma hatası: {response.status_code}")
                if retry_count < 2:
                    wait_time = (retry_count + 1) * 5
                    print(f"  ⏸️  {wait_time} saniye bekleniyor, tekrar deneniyor... ({retry_count + 1}/2)")
                    time.sleep(wait_time)
                    self.reset_session()
                    return self.get_mevzuat_types(retry_count=retry_count + 1)
                return None
        except requests.exceptions.Timeout as timeout_err:
            if retry_count < 3:
                print(f"  ⚠ Mevzuat türleri timeout hatası - {retry_count + 1}/3 tekrar deneniyor...")
                time.sleep(2)
                return self.get_mevzuat_types(retry_count=retry_count + 1)
            else:
                print(f"✗ Mevzuat türleri timeout hatası - Max retry sayısına ulaşıldı")
                return None
        except requests.exceptions.ConnectionError as conn_err:
            if retry_count < 2:
                print(f"  ⚠ Mevzuat türleri bağlantı hatası - {retry_count + 1}/2 tekrar deneniyor...")
                time.sleep(5)
                self.reset_session()
                return self.get_mevzuat_types(retry_count=retry_count + 1)
            else:
                print(f"✗ Mevzuat türleri bağlantı hatası - Max retry sayısına ulaşıldı")
                return None
        except Exception as e:
            error_msg = str(e).lower()
            if "timeout" in error_msg and retry_count < 3:
                print(f"  ⚠ Mevzuat türleri timeout hatası - {retry_count + 1}/3 tekrar deneniyor...")
                time.sleep(2)
                return self.get_mevzuat_types(retry_count=retry_count + 1)
            
            print(f"✗ Mevzuat türleri alma hatası: {e}")
            import traceback
            traceback.print_exc()
            return None
    
    def select_mevzuat_type(self, mevzuat_types: List[Dict]) -> Optional[Dict]:
        """Kullanıcıdan mevzuat türü seçmesini iste"""
        if not mevzuat_types:
            print("  ⚠ Mevzuat türü bulunamadı!")
            return None
        
        print("\n" + "="*60)
        print("MEVZUAT TÜRLERİ")
        print("="*60)
        
        for idx, mevzuat_type in enumerate(mevzuat_types, 1):
            mevzuat_tur_id = mevzuat_type.get('mevzuatTurId', 'N/A')
            mevzuat_tur_adi = mevzuat_type.get('mevzuatTurAdi', 'N/A')
            count = mevzuat_type.get('count', 0)
            print(f"{idx:2d}. {mevzuat_tur_adi} (ID: {mevzuat_tur_id}, Adet: {count})")
        
        print("="*60)
        
        while True:
            try:
                choice = input("\nLütfen indirmek istediğiniz mevzuat türünün numarasını girin (çıkmak için 'q'): ").strip()
                
                if choice.lower() == 'q':
                    print("İşlem iptal edildi.")
                    return None
                
                choice_num = int(choice)
                if 1 <= choice_num <= len(mevzuat_types):
                    selected = mevzuat_types[choice_num - 1]
                    print(f"\n✓ Seçilen mevzuat türü: {selected.get('mevzuatTurAdi')} (ID: {selected.get('mevzuatTurId')})")
                    return selected
                else:
                    print(f"⚠ Geçersiz seçim! Lütfen 1-{len(mevzuat_types)} arasında bir sayı girin.")
            except ValueError:
                print("⚠ Geçersiz giriş! Lütfen bir sayı girin.")
            except KeyboardInterrupt:
                print("\n\nİşlem kullanıcı tarafından durduruldu.")
                return None
    
    def get_db_path(self, mevzuat_type: Dict) -> str:
        """Mevzuat türüne göre veritabanı dosya yolu oluştur"""
        mevzuat_tur_id = mevzuat_type.get('mevzuatTurId')
        mevzuat_tur = mevzuat_type.get('mevzuatTur', 'UNKNOWN')
        
        # Mevzuat türüne göre klasör oluştur
        db_filename = f"mevzuat_{mevzuat_tur_id}_{mevzuat_tur}.db"
        db_path = os.path.join(self.db_base_path, db_filename)
        
        return db_path
    
    def get_db_connection(self, db_path: str):
        """DB bağlantısı al (cache'den veya yeni)"""
        if db_path not in self.db_connections:
            # Klasörü oluştur
            os.makedirs(os.path.dirname(db_path), exist_ok=True)
            
            conn = sqlite3.connect(db_path, check_same_thread=False)
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("PRAGMA synchronous=NORMAL")
            self._create_tables(conn)
            self.db_connections[db_path] = conn
            self.db_locks[db_path] = threading.Lock()
        
        return self.db_connections[db_path], self.db_locks[db_path]
    
    def _create_tables(self, conn):
        """Tablo ve FTS5 indeksleri oluştur"""
        cursor = conn.cursor()
        
        # Ana tablo
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS mevzuat (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                title TEXT NOT NULL,
                url TEXT UNIQUE NOT NULL,
                content TEXT,
                metadata_json TEXT,
                mevzuat_tur_id INTEGER,
                mevzuat_tur TEXT,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        
        # Normal indeksler
        cursor.execute("CREATE INDEX IF NOT EXISTS idx_url ON mevzuat(url)")
        cursor.execute("CREATE INDEX IF NOT EXISTS idx_created_at ON mevzuat(created_at)")
        cursor.execute("CREATE INDEX IF NOT EXISTS idx_mevzuat_tur_id ON mevzuat(mevzuat_tur_id)")
        
        # FTS5 tablosu (eğer destekleniyorsa)
        if FTS5_AVAILABLE:
            try:
                cursor.execute("""
                    CREATE VIRTUAL TABLE IF NOT EXISTS mevzuat_fts USING fts5(
                        title,
                        content,
                        content=mevzuat,
                        content_rowid=id,
                        tokenize='unicode61'
                    )
                """)
                
                # Trigger: Yeni kayıt eklendiğinde FTS5'e de ekle
                cursor.execute("""
                    CREATE TRIGGER IF NOT EXISTS mevzuat_fts_insert AFTER INSERT ON mevzuat BEGIN
                        INSERT INTO mevzuat_fts(rowid, title, content) VALUES (new.id, new.title, new.content);
                    END
                """)
                
                # Trigger: Kayıt güncellendiğinde FTS5'i de güncelle
                cursor.execute("""
                    CREATE TRIGGER IF NOT EXISTS mevzuat_fts_update AFTER UPDATE ON mevzuat BEGIN
                        UPDATE mevzuat_fts SET title = new.title, content = new.content WHERE rowid = new.id;
                    END
                """)
                
                # Trigger: Kayıt silindiğinde FTS5'ten de sil
                cursor.execute("""
                    CREATE TRIGGER IF NOT EXISTS mevzuat_fts_delete AFTER DELETE ON mevzuat BEGIN
                        DELETE FROM mevzuat_fts WHERE rowid = old.id;
                    END
                """)
            except Exception as e:
                with self.print_lock:
                    print(f"  ⚠ FTS5 tablosu oluşturulamadı: {e}")
        
        conn.commit()


def main():
    """Ana fonksiyon"""
    print("="*60)
    print("MEVZUAT İNDİRME ARACI")
    print("="*60)
    print()
    
    scraper = MevzuatScraperSQLite()
    
    # Mevzuat türlerini al
    print("\n📋 Mevzuat türleri alınıyor...")
    mevzuat_types = scraper.get_mevzuat_types()
    
    if not mevzuat_types:
        print("✗ Mevzuat türleri alınamadı!")
        return
    
    print(f"✓ {len(mevzuat_types)} mevzuat türü bulundu.")
    
    # Kullanıcıdan mevzuat türü seçmesini iste
    selected_type = scraper.select_mevzuat_type(mevzuat_types)
    
    if not selected_type:
        print("İşlem sonlandırıldı.")
        return
    
    # Veritabanı yolunu oluştur
    db_path = scraper.get_db_path(selected_type)
    print(f"\n📁 Veritabanı yolu: {db_path}")
    
    # Veritabanı bağlantısını test et
    try:
        conn, lock = scraper.get_db_connection(db_path)
        with lock:
            cursor = conn.cursor()
            cursor.execute("SELECT COUNT(*) FROM mevzuat")
            count = cursor.fetchone()[0]
            print(f"✓ Veritabanı hazır (Mevcut kayıt sayısı: {count})")
    except Exception as e:
        print(f"✗ Veritabanı hatası: {e}")
        return
    
    print("\n✓ Mevzuat türü seçildi ve veritabanı hazırlandı.")
    print("  (İndirme işlemi bir sonraki aşamada eklenecek)")


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("\n\n⚠ Script kullanıcı tarafından durduruldu!")
    except Exception as e:
        print(f"\n✗ Beklenmeyen hata: {e}")
        import traceback
        traceback.print_exc()

