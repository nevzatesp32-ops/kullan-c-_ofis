"""
Yargıtay Karar Arama ve Görüntüleme Scripti - Modüler Versiyon
- Kararları SQLite veritabanına kaydeder
- Mahkeme türü + mahkeme bazlı sharding (her mahkeme için ayrı DB)
- Modüler yapı: config, pcloud, database, scraper modülleri
"""
import json
import os
import sqlite3
import time
import subprocess
from typing import List, Dict, Optional, Tuple
from pathlib import Path
import threading
import queue
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime
import tempfile

# Modülleri import et
from yargitay_config import get_env_var, PCLOUD_BASE_PATH, PCLOUD_CHECKPOINT_PATH
from yargitay_pcloud import PCloudClient
from yargitay_database import DatabaseManager
from yargitay_scraper import YargitayScraper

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
        
        # Temel ayarlar
        self.base_url = "https://karararama.yargitay.gov.tr"
        self.print_lock = threading.Lock()
        self.temp_dir = tempfile.gettempdir()
        self.pcloud_base_path = PCLOUD_BASE_PATH
        self.pcloud_checkpoint_path = PCLOUD_CHECKPOINT_PATH
        
        # Modül instance'larını oluştur
        print("   🔄 Modüller oluşturuluyor...")
        sys.stdout.flush()
        
        # pCloud client
        self.pcloud_client = PCloudClient(self.temp_dir, self.print_lock)
        self.pcloud_enabled = self.pcloud_client.pcloud_enabled
        
        # Database manager
        self.db_manager = DatabaseManager(
            self.pcloud_client,
            self.temp_dir,
            self.pcloud_base_path,
            self.print_lock
        )
        
        # Scraper
        self.scraper = YargitayScraper(self.base_url, self.print_lock)
        
        # pCloud durumu bilgilendirmesi
        if self.pcloud_enabled:
            if self.pcloud_client.pcloud_email and self.pcloud_client.pcloud_password:
                print(f"   ✅ pCloud entegrasyonu aktif (Data Center: {self.pcloud_client.pcloud_data_center})")
                sys.stdout.flush()
            else:
                print(f"   ⚠ pCloud entegrasyonu aktif ama email/password bulunamadı")
                print(f"      PCLOUD_EMAIL ve PCLOUD_PASSWORD environment variable'larını ayarlayın")
                sys.stdout.flush()
        else:
            print(f"   ℹ pCloud entegrasyonu devre dışı (PCLOUD_ENABLED=false)")
            sys.stdout.flush()
        
        # Captcha sayacı
        self.captcha_count = 0
        self.last_captcha_time = 0
        self.skipped_decisions = []
        self.skipped_pages = []
        self.failed_save_decisions = []
        self.pending_saves = []
        self.corrupted_db_files = []
        self.last_db_check_time = 0
        
        # Performans optimizasyonu: Batch yükleme
        self.dirty_databases = self.db_manager.dirty_databases  # Referans olarak kullan
        self.upload_batch_size = 10
        self.upload_interval = 30
        self.last_upload_time = 0
        self.upload_thread_running = False
        
        # Karar sayacı - her 50 kararda bir pCloud'a yükleme
        self.saved_since_last_upload = 0
        self.upload_decision_threshold = 50  # Her 50 kararda bir yükleme yap
        
        # URL cache ve lock'lar (database manager'dan referans)
        self.url_cache = self.db_manager.url_cache
        self.url_cache_lock = self.db_manager.url_cache_lock
        
        # Worker sayıları
        self.download_workers = 2  # Paralel indirme işçi sayısı
        self.save_workers = 5  # Paralel kayıt işçi sayısı
        
        # Checkpoint bilgileri
        self.current_query = None
        self.current_page = 1
        self.current_total_saved = 0
        self.current_total_processed = 0
        self.checkpoint_lock = threading.Lock()
        
        # Checkpoint throttle (çok sık checkpoint oluşturmayı önlemek için)
        self.last_checkpoint_time = 0
        self.checkpoint_interval = 30  # En az 30 saniye arayla checkpoint oluştur
        self.pending_checkpoint_upload = False  # Bekleyen checkpoint yüklemesi var mı?
        
        print("   ✓ Modüller oluşturuldu")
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
        from pathlib import Path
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
                        # Kısa bekleme (rate limiting için)
                        time.sleep(0.2)  # 200ms bekle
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
                        # Kısa bekleme (rate limiting için)
                        time.sleep(0.3)  # 300ms bekle (indirme işlemi için biraz daha uzun)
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
            
            # Skipped decisions'ı dene (decision_data olanlar ve "Karar alınamadı" durumundakiler)
            skipped_retry_count = 0
            if len(self.skipped_decisions) > 0:
                for skipped in self.skipped_decisions[:]:  # Kopya al
                    # Süre kontrolü - periyot süresinin %80'ini skipped kararlara ayır
                    if time.time() - period_failed_start > max_failed_time:
                        break
                    
                    # decision_data varsa kontrol et
                    decision_data = skipped.get('decision_data')
                    if decision_data:
                        # Zaten varsa listeden çıkar
                        if self.check_url_in_db(skipped['url'], decision_data):
                            self.skipped_decisions.remove(skipped)
                            continue
                    
                    # "Karar alınamadı" veya "needs_redownload" durumundakileri tekrar dene
                    reason = skipped.get('reason', '')
                    needs_redownload = skipped.get('needs_redownload', False)
                    
                    if reason and ('Karar alınamadı' in reason or 'None döndü' in reason) or needs_redownload:
                        url = skipped['url']
                        if not url.startswith('http'):
                            url = f"{self.base_url}/{url}"
                        
                        with self.print_lock:
                            print(f"  🔄 Tekrar deneniyor (skipped): {skipped.get('title', url)[:50]}...")
                        # Kısa bekleme (rate limiting için)
                        time.sleep(0.3)  # 300ms bekle (indirme işlemi için)
                        try:
                            decision_detail = self.get_decision_detail(url)
                            if decision_detail and not (isinstance(decision_detail, dict) and decision_detail.get('skipped')):
                                # Metadata'yı güncelle
                                decision_detail['metadata'].update({
                                    'daire': skipped.get('daire', ''),
                                    'esasNo': skipped.get('esasNo', ''),
                                    'kararNo': skipped.get('kararNo', ''),
                                    'kararTarihi': skipped.get('kararTarihi', ''),
                                    'durum': skipped.get('durum', '')
                                })
                                
                                if self.save_to_sqlite(decision_detail, url):
                                    self.skipped_decisions.remove(skipped)
                                    saved_count += 1
                                    skipped_retry_count += 1
                                    if total_saved is not None:
                                        total_saved[0] += 1
                                    with self.print_lock:
                                        print(f"  ✅ Başarıyla kaydedildi (Kalan skipped: {len(self.skipped_decisions)})")
                            elif decision_detail and isinstance(decision_detail, dict) and decision_detail.get('skipped'):
                                # Hala captcha hatası, listede kalsın
                                with self.print_lock:
                                    print(f"  ⚠ Hala captcha hatası, listede kalıyor")
                            else:
                                with self.print_lock:
                                    print(f"  ⚠ Hala alınamadı, listede kalıyor")
                        except Exception as retry_error:
                            with self.print_lock:
                                print(f"  ✗ Tekrar deneme hatası: {retry_error}")
                            continue
                    
                    # Her periyotta sadece bir tane kontrol et (decision_data olmayanlar için)
                    if skipped_retry_count >= 2:  # Her periyotta max 2 tane dene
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
            
            # Checkpoint kaydet (her periyotta) - sadece locale (pCloud'a yükleme upload_dirty_databases'te yapılacak)
            if checkpoint_file and checkpoint_data:
                try:
                    if total_saved is not None:
                        checkpoint_data['total_saved'] = total_saved[0]
                    checkpoint_data['skipped_decisions'] = self.skipped_decisions
                    checkpoint_data['failed_save_decisions'] = self.failed_save_decisions
                    checkpoint_data['url_cache'] = self.url_cache  # Cache'i kaydet
                    
                    # Checkpoint dosyasını geçici dizine yaz (sadece locale)
                    checkpoint_name = os.path.basename(checkpoint_file)
                    temp_checkpoint = Path(self.temp_dir) / "yargitay_checkpoints" / checkpoint_name
                    temp_checkpoint.parent.mkdir(parents=True, exist_ok=True)
                    
                    with open(temp_checkpoint, 'w', encoding='utf-8') as f:
                        json.dump(checkpoint_data, f, ensure_ascii=False, indent=2)
                    
                    # pCloud'a yükleme yapılmamalı - sadece upload_dirty_databases'te yapılacak
                except Exception as e:
                    pass  # Checkpoint hatası sessizce geç
            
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
        
        # Bekleme süresi sonunda kararları pCloud'a yükle
        if len(self.dirty_databases) > 0 and self.pcloud_enabled:
            self.upload_dirty_databases()
            # upload_dirty_databases içinde checkpoint pCloud'a yüklenecek
        
        # Bekleme süresi bittiğinde pCloud'a yükleme yap (eğer varsa)
        if len(self.dirty_databases) > 0 and self.pcloud_enabled:
            self.upload_dirty_databases()
            # upload_dirty_databases içinde checkpoint pCloud'a yüklenecek
        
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
        """Session'ı yeniden başlat ve yeni cookie al"""
        return self.scraper.reset_session()
    
    @property
    def session(self):
        """Session'a erişim için property"""
        return self.scraper.session
    
    # ========== Arama Fonksiyonları ==========
    
    def search(self, query: str, retry_count: int = 0) -> Optional[Dict]:
        """Arama yap ve sonuç sayısını al - karararama.yargitay.gov.tr formatı"""
        import sys
        import time
        
        print(f"🔍 Arama yapılıyor: '{query}'...")
        sys.stdout.flush()
        
        # İlk sayfayı çekerek toplam sonuç sayısını al
        json_response = self.get_search_results(query, page=1, page_size=10)  # page_size=10 olarak düzeltildi
        
        if not json_response:
            # Retry mekanizması - sunucu yanıt vermiyorsa tekrar dene
            if retry_count < 3:  # Max 3 retry
                wait_time = (retry_count + 1) * 5  # 5s, 10s, 15s
                print(f"  ⚠ Arama sonucu alınamadı (None) - {retry_count + 1}/3 tekrar deneniyor...")
                print(f"  ⏸️  {wait_time} saniye bekleniyor...")
                time.sleep(wait_time)
                # Session'ı yeniden başlat
                self.reset_session()
                return self.search(query, retry_count=retry_count + 1)
            else:
                print("  ✗ Arama sonucu alınamadı - Max retry sayısına ulaşıldı")
            return None
        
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
            return self.search(query, retry_count=0)  # Captcha için retry_count sıfırla
        
        if 'data' in json_response:
            data = json_response.get('data', {})
            
            # None kontrolü - retry mekanizması ekle
            if data is None:
                # Retry mekanizması - sunucu yanıt vermiyorsa tekrar dene
                if retry_count < 3:  # Max 3 retry
                    wait_time = (retry_count + 1) * 5  # 5s, 10s, 15s
                    print(f"  ⚠ Data None, boş sonuç - {retry_count + 1}/3 tekrar deneniyor...")
                    print(f"  ⏸️  {wait_time} saniye bekleniyor...")
                    time.sleep(wait_time)
                    # Session'ı yeniden başlat
                    self.reset_session()
                    return self.search(query, retry_count=retry_count + 1)
                else:
                    print("  ✗ Data None - Max retry sayısına ulaşıldı")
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
                print(f"   Response keys: {list(json_response.keys()) if isinstance(json_response, dict) else 'Not a dict'}")
                time.sleep(wait_time)
                # Session'ı yeniden başlat
                self.reset_session()
                return self.search(query, retry_count=retry_count + 1)
            else:
                print(f"✗ Arama sonuçları alınamadı: 'data' anahtarı bulunamadı - Max retry sayısına ulaşıldı")
            print(f"   Response keys: {list(json_response.keys()) if isinstance(json_response, dict) else 'Not a dict'}")
            return None
    
    def get_search_results(self, query: str, page: int = 1, page_size: int = 10, retry_count: int = 0) -> Optional[Dict]:
        """Arama sonuçlarını al - karararama.yargitay.gov.tr formatı (JSON)"""
        import time
        import requests
        
        # Timeout süresini retry sayısına göre artır (30s, 60s, 120s)
        timeout = 30 + (retry_count * 30)
        if timeout > 120:
            timeout = 120  # Max 120 saniye
        
        try:
            # Temel HTTP işlemini scraper modülüne yönlendir
            json_data = self.scraper.get_search_results(query, page, page_size, retry_count)
            
            if json_data is None:
                # Retry mekanizması
                if retry_count < 3:
                    print(f"  ⚠ Timeout hatası (sayfa {page}, timeout={timeout}s) - {retry_count + 1}/3 tekrar deneniyor...")
                    time.sleep(2)
                    return self.get_search_results(query, page, page_size, retry_count=retry_count + 1)
                else:
                    print(f"✗ Timeout hatası (sayfa {page}) - Max retry sayısına ulaşıldı")
                    return None
                    
                    # Captcha kontrolü
                    metadata = json_data.get('metadata', {})
                    fmt_type = metadata.get('FMTY', '')
                    fmte = metadata.get('FMTE', '')
                    
                    if fmt_type == 'ERROR' and 'DisplayCaptcha' in str(fmte):
                        self.captcha_count += 1
                        self.last_captcha_time = time.time()
                        
                        print(f"  ⚠ Captcha hatası (sayfa {page}) - Toplam: {self.captcha_count}")
                        print(f"  ⏸️  10 saniye bekleniyor (bekleyen kararlar kaydediliyor), sonra tekrar denenecek...")
                        self.wait_with_save(10)
                        
                        # Session'ı yeniden başlat (yeni cookie al)
                        self.reset_session()
                        
                        # Tekrar dene (recursive call)
                        print(f"  🔄 Sayfa {page} tekrar deneniyor...")
                return self.get_search_results(query, page, page_size, retry_count=0)  # Captcha için retry_count sıfırla
                    
                    return json_data
            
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
        """Arama sonuçlarını parse et - karararama.yargitay.gov.tr JSON formatı"""
        return self.scraper.parse_results(json_response)
    
    # ========== Karar İndirme ==========
    
    def get_decision_detail(self, url: str, retry_count: int = 0) -> Optional[Dict]:
        """Karar detayını al - karararama.yargitay.gov.tr formatı"""
        import time
        from bs4 import BeautifulSoup
        start_time = time.time()
        
        try:
            # URL'den karar ID'sini çıkar
            karar_id = url
            if 'id=' in url:
                karar_id = url.split('id=')[-1].split('&')[0]
            elif '/' in url:
                karar_id = url.rstrip('/').split('/')[-1]
            
            # Temel HTTP işlemini scraper modülüne yönlendir
            json_data = self.scraper.get_decision_detail(url, retry_count)
            
            if json_data is None:
                return None
            
            # Captcha kontrolü
                    metadata = json_data.get('metadata', {})
                    fmt_type = metadata.get('FMTY', '')
                    fmc = metadata.get('FMC', '')
                    fmte = metadata.get('FMTE', '')
                    
                    if fmt_type == 'ERROR' and 'DisplayCaptcha' in str(fmte):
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
                        body = soup.find('body')
                        if body:
                            fonts = body.find_all('font')
                            for font in fonts:
                                text = font.get_text(strip=True)
                                if 'KARAR' in text or 'ESAS NO' in text:
                                    lines = text.split('\n')[:5]
                                    title = ' '.join([l.strip() for l in lines if l.strip()])[:200]
                                    break
                    
                    # İçerik çıkar (body'den)
                    content = ""
                    body = soup.find('body')
                    if body:
                        content = body.get_text(separator='\n', strip=True)
                    
                    # Eğer içerik yoksa HTML'i direkt kullan
                    if not content or len(content.strip()) < 100:
                        content = html_content
                    
                    # Metadata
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
        # Şimdilik varsayılan değerler
        court_type = 'yargitay'
        court_name = 'unknown'
        
        return (court_type, court_name)
    
    def get_pcloud_path(self, decision_data: Dict) -> str:
        """Metadata'dan pCloud path'i oluştur"""
        return self.db_manager.get_pcloud_path(decision_data)
    
    def get_temp_db_path(self, pcloud_path: str) -> Path:
        """pCloud path'inden geçici dosya path'i oluştur"""
        return self.db_manager.get_temp_db_path(pcloud_path)
    
    def pcloud_download_checkpoint(self, checkpoint_name: str) -> Optional[Path]:
        """pCloud'dan checkpoint dosyasını indir"""
        return self.pcloud_client.download_checkpoint(checkpoint_name)
    
    def pcloud_list_databases(self) -> List[str]:
        """pCloud'dan tüm decisions.db dosyalarının path'lerini al"""
        return self.pcloud_client.list_databases()
    
    def pcloud_download_file(self, pcloud_path: str) -> Optional[Path]:
        """pCloud'dan dosya indir ve geçici dizine kaydet"""
        # Corrupted files'i senkronize et
        self.pcloud_client.corrupted_db_files = self.corrupted_db_files
        return self.pcloud_client.download_file(pcloud_path, self.get_temp_db_path)
    
    def pcloud_login(self) -> bool:
        """pCloud'a email/password ile giriş yap"""
        return self.pcloud_client.login()
    
    def pcloud_ensure_folder(self, folder_path: str) -> Optional[int]:
        """pCloud'ta klasör oluştur (yoksa) ve folder ID döndür"""
        return self.pcloud_client.ensure_folder(folder_path)
    
    def pcloud_upload_file(self, file_path: Path, pcloud_path: str) -> bool:
        """pCloud'a dosya yükle"""
        return self.pcloud_client.upload_file(file_path, pcloud_path)
    
    # pCloud property'leri (geriye uyumluluk için)
    @property
    def pcloud_auth_token(self):
        return self.pcloud_client.pcloud_auth_token
    
    @pcloud_auth_token.setter
    def pcloud_auth_token(self, value):
        self.pcloud_client.pcloud_auth_token = value
    
    @property
    def pcloud_email(self):
        return self.pcloud_client.pcloud_email
    
    @property
    def pcloud_password(self):
        return self.pcloud_client.pcloud_password
    
    @property
    def pcloud_api_url(self):
        return self.pcloud_client.pcloud_api_url
    
    @property
    def db_file_cache(self):
        return self.pcloud_client.db_file_cache
    
    @property
    def db_cache_ttl(self):
        return self.pcloud_client.db_cache_ttl
    
    def get_db_connection(self, pcloud_path: str):
        """pCloud'dan veritabanını indir, geçici dizinde aç ve bağlantı döndür"""
        import time
        import sqlite3
        
        # Corrupted files'i senkronize et
        self.db_manager.corrupted_db_files = self.corrupted_db_files
        
        # Bağlantı cache kontrolü (pCloud path'e göre)
        if pcloud_path in self.db_manager.db_connections:
            try:
                # Hızlı test
                self.db_manager.db_connections[pcloud_path].execute("SELECT 1")
                return self.db_manager.db_connections[pcloud_path], self.db_manager.db_locks[pcloud_path]
            except:
                # Bozuk, cache'den çıkar
                try:
                    self.db_manager.db_connections[pcloud_path].close()
                except:
                    pass
                del self.db_manager.db_connections[pcloud_path]
                if pcloud_path in self.db_manager.db_locks:
                    del self.db_manager.db_locks[pcloud_path]
        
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
                # Bozuk veritabanı tespit edildi
                if pcloud_path not in self.corrupted_db_files:
                    self.corrupted_db_files.append(pcloud_path)
                    with self.print_lock:
                        print(f"  ⚠ Bozuk veritabanı tespit edildi: {pcloud_path}")
                
                # ÖNCE VERİ KURTARMA DENEMESİ YAP
                recovered_db_path = None
                backup_path = None
                if temp_path.exists():
                    with self.print_lock:
                        print(f"  🔄 Bozuk veritabanından veri kurtarılıyor...")
                    
                    # Veri kurtarma dene
                    recovered_db_path = self.recover_corrupted_database(temp_path, pcloud_path)
                    
                    # Bozuk dosyayı yedekle (kurtarma başarılı olsa da olmasa da)
                    backup_dir = temp_path.parent / "corrupted_backups"
                    backup_dir.mkdir(exist_ok=True)
                    backup_path = backup_dir / f"{temp_path.stem}_corrupted_{int(time.time())}.db"
                    try:
                        import shutil
                        shutil.copy2(temp_path, backup_path)
                        with self.print_lock:
                            print(f"  💾 Bozuk dosya yedeklendi: {backup_path}")
                    except Exception as backup_error:
                        with self.print_lock:
                            print(f"  ⚠ Yedekleme başarısız: {backup_error}")
                        backup_path = None
                
                # Bozuk dosyayı sil
                if temp_path.exists():
                    try:
                        temp_path.unlink()
                        with self.print_lock:
                            print(f"  🔄 Bozuk veritabanı dosyası silindi")
                    except:
                        pass
                
                # Cache'den çıkar
                if pcloud_path in self.db_file_cache:
                    del self.db_file_cache[pcloud_path]
                
                # Yeni dosya oluştur veya kurtarılan dosyayı kullan
                if recovered_db_path and recovered_db_path.exists():
                    # Kurtarılan dosyayı kullan
                    original_path = self.get_temp_db_path(pcloud_path)
                    original_path.parent.mkdir(parents=True, exist_ok=True)
                    try:
                        import shutil
                        shutil.move(str(recovered_db_path), str(original_path))
                        temp_path = original_path
                        with self.print_lock:
                            print(f"  ✅ Kurtarılan veriler yeni veritabanına aktarıldı")
                    except:
                        temp_path = recovered_db_path
                else:
                    # Kurtarma başarısız, URL'leri çıkar ve yeniden indirme listesine ekle
                    # Yedek dosya zaten alınmış (backup_path)
                    if backup_path and backup_path.exists():
                        with self.print_lock:
                            print(f"  🔍 Bozuk dosyadan URL'ler çıkarılıyor...")
                        extracted_urls = self.extract_urls_from_corrupted_database(backup_path)
                        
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
                                    'needs_redownload': True  # Yeniden indirme flag'i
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
                                print(f"  ⚠ Bozuk dosyadan URL çıkarılamadı")
                    
                    # Yeni dosya oluştur
                    temp_path = self.get_temp_db_path(pcloud_path)
                    temp_path.parent.mkdir(parents=True, exist_ok=True)
                
                conn = sqlite3.connect(str(temp_path), check_same_thread=False)
                conn.execute("PRAGMA journal_mode=WAL")
                conn.execute("PRAGMA synchronous=NORMAL")
                self._create_tables(conn)
            else:
                # Diğer veritabanı hataları
                raise
        
        # Cache'e ekle (db_manager'a da ekle)
        self.db_manager.db_connections[pcloud_path] = conn
        self.db_manager.db_locks[pcloud_path] = threading.Lock()
        
        return conn, self.db_manager.db_locks[pcloud_path]
    
    def _create_tables(self, conn):
        """Tablo ve FTS5 indeksleri oluştur"""
        return self.db_manager._create_tables(conn)
    
    def check_url_in_db(self, url: str, decision_data: Optional[Dict] = None, result_dict: Optional[Dict] = None) -> bool:
        """URL'nin veritabanında olup olmadığını kontrol et"""
        return self.db_manager.check_url_in_db(
            url, decision_data, result_dict, self.base_url,
            self.url_cache, self.url_cache_lock,
            self.pcloud_list_databases
        )
    
    def get_decision_from_db(self, url: str, decision_data: Optional[Dict] = None) -> Optional[Dict]:
        """Veritabanından kararı al"""
        return self.db_manager.get_decision_from_db(
            url, decision_data, self.base_url, self.pcloud_list_databases
        )
    
    def save_to_sqlite(self, decision_data: Dict, url: str = None) -> bool:
        """Tek bir kararı SQLite'a kaydet"""
        result = self.db_manager.save_to_sqlite(
            decision_data, url, self.base_url,
            self.corrupted_db_files, self.failed_save_decisions,
            self.dirty_databases, self.url_cache, self.url_cache_lock
        )
        
        # Başarılı kayıt sonrası sayacı artır ve gerekirse checkpoint locale kaydet
        if result:
            self.saved_since_last_upload += 1
            if self.saved_since_last_upload >= self.upload_decision_threshold:
                # Her 50 kararda checkpoint locale kaydet (pCloud'a yükleme yapma)
                self.create_checkpoint_locally()
                self.saved_since_last_upload = 0
        
        return result
    
    def save_to_sqlite_batch(self, decisions_list: List[Dict]) -> int:
        """Birden fazla kararı toplu olarak SQLite'a kaydet"""
        saved_count = self.db_manager.save_to_sqlite_batch(
            decisions_list, self.base_url,
            self.corrupted_db_files, self.failed_save_decisions,
            self.dirty_databases, self.url_cache, self.url_cache_lock
        )
        
        # Başarılı kayıt sonrası sayacı artır ve gerekirse checkpoint locale kaydet
        if saved_count > 0:
            self.saved_since_last_upload += saved_count
            if self.saved_since_last_upload >= self.upload_decision_threshold:
                # Her 50 kararda checkpoint locale kaydet (pCloud'a yükleme yapma)
                self.create_checkpoint_locally()
                self.saved_since_last_upload = 0
        
        return saved_count
        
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
        
        original_url = url  # Debug için sakla
        
        # URL'yi temizle (base URL'i çıkar)
        base_url = f"{self.base_url}/"
        if url.startswith(base_url):
            url = url[len(base_url):]
        
        # pcloud_path'i belirle
        pcloud_path = None
        daire = None
        if decision_data:
            try:
                pcloud_path = self.get_pcloud_path(decision_data)
            except Exception as e:
            return False
        elif result_dict:
            try:
                daire = result_dict.get('daire', '')
                if not daire:
                    # Debug: daire bilgisi yok
                    return False
                temp_decision_data = {'metadata': {'daire': daire}}
                pcloud_path = self.get_pcloud_path(temp_decision_data)
            except Exception as e:
                return False
        else:
            # decision_data ve result_dict yoksa kontrol edemeyiz
            return False
                
        # Cache kontrolü (thread-safe) - yedekscript.py'deki gibi
        # pcloud_path hesaplanamazsa cache kontrolü yapamayız, False döndür (kaydet)
        if not pcloud_path:
                    return False
                
        # Sadece cache kontrolü (thread-safe) - bu dosya için cache var mı?
        with self.url_cache_lock:
            if pcloud_path in self.url_cache and url in self.url_cache[pcloud_path]:
                return self.url_cache[pcloud_path][url]
        
        # Cache'de yok - False döndür (cache checkpoint'ten yüklendi ve checkpoint pCloud'a yüklendiğinde oluşturuldu)
        # Yani cache'de olmayan URL'ler pCloud'ta da yok
        return False
    
    def initialize_url_cache_from_pcloud(self):
        """Cache yoksa pCloud'dan veritabanlarını indir ve URL cache'ini sıfırdan oluştur"""
        if not self.pcloud_enabled:
            return
        
        # Önce pCloud'a login ol
        if not self.pcloud_auth_token:
            with self.print_lock:
                print("   🔐 pCloud'a login olunuyor...")
            if not self.pcloud_login():
                with self.print_lock:
                    print("   ⚠ pCloud'a login olunamadı, cache oluşturulamadı")
                return
        
        with self.print_lock:
            print("   📥 pCloud'dan veritabanları indiriliyor ve URL cache sıfırdan oluşturuluyor...")
        
        try:
            import sqlite3
            
            # Cache'i sıfırdan oluştur (mevcut cache'i temizle)
            with self.url_cache_lock:
                self.url_cache = {}
            
            # pCloud'dan tüm veritabanlarını listele
            db_paths = self.pcloud_list_databases()
            if not db_paths:
                with self.print_lock:
                    print("   ℹ️  pCloud'da veritabanı bulunamadı")
                return
            
            with self.print_lock:
                print(f"   📋 {len(db_paths)} veritabanı bulundu, URL cache oluşturuluyor...")
            
            # Her veritabanını indir ve URL'lerini cache'e ekle
            for i, pcloud_path in enumerate(db_paths, 1):
                try:
                    # Veritabanını indir
                    temp_path = self.pcloud_download_file(pcloud_path)
                    if not temp_path or not temp_path.exists():
                        continue
                    
                    # Veritabanından URL'leri oku ve mükerrer kayıtları temizle
                    try:
                        conn = sqlite3.connect(str(temp_path), timeout=10)
                        cursor = conn.cursor()
                        
                        # Mükerrer URL'leri tespit et ve temizle
                        # Her URL için sadece en son eklenen kaydı (MAX(id)) tut, diğerlerini sil
                        cursor.execute("""
                            DELETE FROM decisions 
                            WHERE id NOT IN (
                                SELECT MAX(id) 
                                FROM decisions 
                                GROUP BY url
                            )
                        """)
                        deleted_count = cursor.rowcount
                        
                        if deleted_count > 0:
                            conn.commit()
                            # WAL checkpoint yap
                            conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
                            conn.commit()
                            # Temizlenen veritabanını pCloud'a yüklemek için işaretle
                            with self.dirty_databases_lock:
                                self.dirty_databases.add(pcloud_path)
                            with self.print_lock:
                                print(f"   🧹 {deleted_count} mükerrer kayıt temizlendi ({pcloud_path})")
                        
                        # URL'leri oku
                        cursor.execute("SELECT url FROM decisions")
                        rows = cursor.fetchall()
                        conn.close()
                        
                        # URL'leri cache'e ekle (sıfırdan oluştur)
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
                            
                            url_count = len(self.url_cache[pcloud_path])
                            if i % 10 == 0 or i == len(db_paths):
                                with self.print_lock:
                                    print(f"   📊 {i}/{len(db_paths)} veritabanı işlendi (Toplam {url_count} URL cache'e eklendi)")
                    except Exception as db_error:
                        with self.print_lock:
                            print(f"   ⚠ Veritabanı okunamadı ({pcloud_path}): {db_error}")
                        continue
                except Exception as e:
                    with self.print_lock:
                        print(f"   ⚠ Veritabanı indirilemedi ({pcloud_path}): {e}")
                    continue
            
            # Toplam cache istatistiği
            with self.url_cache_lock:
                total_urls = sum(len(urls) for urls in self.url_cache.values())
            with self.print_lock:
                print(f"   ✅ URL cache oluşturuldu: {len(self.url_cache)} veritabanı, {total_urls} URL")
        except Exception as e:
            with self.print_lock:
                print(f"   ⚠ URL cache oluşturulurken hata: {e}")
    
    def _load_cache_from_checkpoints(self):
        """Checkpoint'lerden cache'i yükle (yedekscript.py'deki gibi)"""
        if not self.pcloud_enabled:
            return
        
        # Önce pCloud'a login ol
        if not self.pcloud_auth_token:
            if not self.pcloud_login():
                return
        
        try:
            # Checkpoint klasöründeki tüm checkpoint dosyalarını listele
            checkpoint_paths = self._list_checkpoints_from_pcloud()
            if not checkpoint_paths:
                with self.print_lock:
                    print("  ℹ️  Checkpoint dosyası bulunamadı")
                return
            
            # En son checkpoint'i bul (en güncel cache için)
            # Checkpoint dosyalarını tarih/saat sırasına göre sırala
            checkpoint_paths_sorted = sorted(checkpoint_paths, reverse=True)
            
            # En son checkpoint'i yükle
            latest_checkpoint_path = checkpoint_paths_sorted[0]
            checkpoint_name = latest_checkpoint_path.split('/')[-1]
            temp_checkpoint = self.pcloud_download_checkpoint(checkpoint_name)
            
            if not temp_checkpoint or not temp_checkpoint.exists():
                with self.print_lock:
                    print("  ℹ️  Checkpoint dosyası indirilemedi")
                return
            
            # Checkpoint'ten cache'i oku (yedekscript.py'deki gibi direkt atama)
            try:
                import json
                with open(temp_checkpoint, 'r', encoding='utf-8') as f:
                    checkpoint_data = json.load(f)
                
                # Cache'i direkt olarak yükle (birleştirme değil, direkt atama)
                loaded_cache = checkpoint_data.get('url_cache', {})
                if isinstance(loaded_cache, dict):
                    with self.url_cache_lock:
                        self.url_cache = loaded_cache
                    with self.print_lock:
                        print(f"  ✅ Cache yüklendi ({len(loaded_cache)} dosya için cache mevcut)")
                else:
                    with self.print_lock:
                        print(f"  ℹ️  Cache yüklenemedi (geçersiz format)")
            except Exception as json_error:
                with self.print_lock:
                    print(f"  ⚠ Checkpoint okunamadı: {json_error}")
        except Exception as e:
            with self.print_lock:
                print(f"  ⚠ Checkpoint'lerden cache yüklenirken hata: {e}")
    
    def _list_checkpoints_from_pcloud(self) -> List[str]:
        """pCloud'dan checkpoint klasöründeki tüm checkpoint dosyalarını listele"""
        import requests
        
        try:
            checkpoint_paths = []
            folder_id = self.pcloud_client.ensure_folder(self.pcloud_checkpoint_path)
                if folder_id is None:
                return []
                
                response = requests.get(
                f"{self.pcloud_client.pcloud_api_url}/listfolder",
                params={'auth': self.pcloud_auth_token, 'folderid': folder_id},
                    timeout=30
                )
                
                if response.status_code != 200:
                return []
                
                data = response.json()
                if data.get('result') != 0:
                return []
                
                contents = data.get('metadata', {}).get('contents', [])
                for item in contents:
                if item.get('isfolder', 0) == 0:  # Dosya ise
                    name = item.get('name', '')
                    if name.endswith('.json') and name.startswith('checkpoint_'):
                        checkpoint_paths.append(f"{self.pcloud_checkpoint_path}/{name}")
            
            return checkpoint_paths
            
            except Exception as e:
                    with self.print_lock:
                print(f"   ⚠ Checkpoint listesi alınamadı: {e}")
            return []
    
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
                    if pcloud_path in self.db_manager.db_connections:
                        try:
                            self.db_manager.db_connections[pcloud_path].close()
                        except:
                            pass
                        del self.db_manager.db_connections[pcloud_path]
                        if pcloud_path in self.db_manager.db_locks:
                            del self.db_manager.db_locks[pcloud_path]
                    
                    # corrupted_db_files listesine ekle
                    if pcloud_path not in self.corrupted_db_files:
                        self.corrupted_db_files.append(pcloud_path)
                        with self.print_lock:
                            print(f"  ⚠ Bozuk veritabanı listeye eklendi: {pcloud_path}")
                    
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
                if pcloud_path in self.db_manager.db_connections:
                    try:
                        conn = self.db_manager.db_connections[pcloud_path]
                        # WAL checkpoint yap
                        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
                        conn.commit()
                        conn.close()
                    except:
                        try:
                            self.db_manager.db_connections[pcloud_path].close()
                        except:
                            pass
                    del self.db_manager.db_connections[pcloud_path]
                    if pcloud_path in self.db_manager.db_locks:
                        del self.db_manager.db_locks[pcloud_path]
                
                # pCloud'a yükle (yedek script'teki gibi - lock burada)
                with self.pcloud_client.pcloud_lock:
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
            
            # Kararlar pCloud'a yüklendi, checkpoint'i de pCloud'a yükle
            self.create_checkpoint_after_upload()
    
    def create_checkpoint_locally(self):
        """Checkpoint'i sadece locale kaydet (pCloud'a yükleme yapmaz)"""
        if not self.current_query:
            return  # Query yoksa checkpoint oluşturma
        
        import json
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
                    'url_cache': self.url_cache  # Cache'i kaydet
                }
                
                # Checkpoint dosyasını geçici dizine yaz
                checkpoint_name = f"checkpoint_{self.current_query}.json"
                temp_checkpoint = Path(self.temp_dir) / "yargitay_checkpoints" / checkpoint_name
                temp_checkpoint.parent.mkdir(parents=True, exist_ok=True)
                
                with open(temp_checkpoint, 'w', encoding='utf-8') as f:
                    json.dump(checkpoint_data, f, ensure_ascii=False, indent=2)
                
                with self.print_lock:
                    print(f"  💾 Checkpoint locale kaydedildi: {checkpoint_name}")
            except Exception as e:
                with self.print_lock:
                    print(f"  ⚠ Checkpoint locale kayıt hatası: {e}")
    
    def create_checkpoint_after_upload(self):
        """pCloud'a yükleme sonrası checkpoint'i pCloud'a yükle (throttle ile)"""
        if not self.current_query:
            return  # Query yoksa checkpoint oluşturma
        
        import json
        import time
        from pathlib import Path
        
        current_time = time.time()
        
        # Throttle kontrolü: Son checkpoint'ten bu yana yeterli süre geçmiş mi?
        if current_time - self.last_checkpoint_time < self.checkpoint_interval:
            # Henüz yeterli süre geçmedi, checkpoint oluşturma ama flag'i set et
            self.pending_checkpoint_upload = True
            return
        
        with self.checkpoint_lock:
            try:
                # Önce locale checkpoint'i güncelle (cache dahil)
                checkpoint_data = {
                    'last_page': self.current_page,
                    'total_saved': self.current_total_saved,
                    'total_processed': self.current_total_processed,
                    'query': self.current_query,
                    'skipped_decisions': self.skipped_decisions,
                    'skipped_pages': self.skipped_pages,
                    'failed_save_decisions': self.failed_save_decisions,
                    'corrupted_db_files': self.corrupted_db_files,
                    'url_cache': self.url_cache  # Cache'i kaydet
                }
                
                checkpoint_name = f"checkpoint_{self.current_query}.json"
                temp_checkpoint = Path(self.temp_dir) / "yargitay_checkpoints" / checkpoint_name
                temp_checkpoint.parent.mkdir(parents=True, exist_ok=True)
                
                # Locale kaydet
                with open(temp_checkpoint, 'w', encoding='utf-8') as f:
                    json.dump(checkpoint_data, f, ensure_ascii=False, indent=2)
                
                # pCloud'a yükle
                if self.pcloud_enabled:
                    pcloud_checkpoint_path = f"{self.pcloud_checkpoint_path}/{checkpoint_name}"
                    with self.pcloud_client.pcloud_lock:
                        if self.pcloud_upload_file(temp_checkpoint, pcloud_checkpoint_path):
                            self.last_checkpoint_time = current_time
                            self.pending_checkpoint_upload = False
                            with self.print_lock:
                                print(f"  ✅ Checkpoint pCloud'a yüklendi: {checkpoint_name}")
            except Exception as e:
                with self.print_lock:
                    print(f"  ⚠ Checkpoint pCloud yükleme hatası: {e}")
    
    def background_uploader(self):
        """Arka planda periyodik olarak veritabanlarını yükle"""
        import time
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
                
                # Bekleyen checkpoint yüklemesi varsa kontrol et
                if self.pending_checkpoint_upload:
                    current_time = time.time()
                    if current_time - self.last_checkpoint_time >= self.checkpoint_interval:
                        # Yeterli süre geçmiş, checkpoint oluştur
                        self.create_checkpoint_after_upload()
            except Exception as e:
                with self.print_lock:
                    print(f"  ⚠ Arka plan yükleme hatası: {e}")
    
    def check_and_repair_corrupted_databases(self):
        """Script ilk çalıştığında tüm veritabanlarını kontrol et, bozuk olanları kurtar/onar"""
        if not self.pcloud_enabled:
            return
        
        # pCloud'a login ol (gerekirse)
        if not self.pcloud_auth_token:
            print("\n🔐 pCloud'a bağlanılıyor...")
            if not self.pcloud_login():
                print("  ⚠ pCloud'a bağlanılamadı, bozuk dosya kontrolü atlanıyor")
                return
            print("  ✅ pCloud'a bağlandı\n")
        
        print("\n🔍 Veritabanları kontrol ediliyor (bozuk dosya kontrolü)...")
        
        # Tüm veritabanlarını listele
        db_paths = self.pcloud_list_databases()
        if not db_paths:
            print("  ℹ️  Henüz veritabanı yok")
            return
        
        corrupted_count = 0
        repaired_count = 0
        recovered_count = 0
        
        for pcloud_path in db_paths:
            try:
                temp_path = self.get_temp_db_path(pcloud_path)
                
                # Dosya var mı kontrol et
                if not temp_path.exists():
                    # Dosya yok, pCloud'dan indir
                    temp_path = self.pcloud_download_file(pcloud_path)
                    if not temp_path or not temp_path.exists():
                        continue
                
                # Dosyayı kontrol et
                try:
                    # Hızlı bağlantı testi
                    test_conn = sqlite3.connect(f'file:{temp_path}?mode=ro', uri=True, timeout=5)
                    test_cursor = test_conn.cursor()
                    test_cursor.execute("SELECT 1")
                    test_conn.close()
                    # Dosya sağlam
                    continue
                except sqlite3.DatabaseError as db_error:
                    error_msg = str(db_error).lower()
                    is_malformed = ("database disk image is malformed" in error_msg or 
                                   "malformed" in error_msg)
                    
                    if not is_malformed:
                        # Diğer hatalar, atla
                        continue
                    
                    # Bozuk dosya tespit edildi
                    corrupted_count += 1
                    print(f"\n  ⚠ Bozuk dosya tespit edildi: {pcloud_path}")
                    
                    # 1. Önce kurtarmayı dene
                    print(f"  🔄 Kurtarma deneniyor...")
                    recovered_db_path = self.recover_corrupted_database(temp_path, pcloud_path)
                    
                    if recovered_db_path and recovered_db_path.exists():
                        # Kurtarma başarılı
                        try:
                            import shutil
                            # Kurtarılan dosyayı orijinal isme taşı
                            original_path = self.get_temp_db_path(pcloud_path)
                            original_path.parent.mkdir(parents=True, exist_ok=True)
                            shutil.move(str(recovered_db_path), str(original_path))
                            print(f"  ✅ Kurtarıldı: {pcloud_path}")
                            recovered_count += 1
                            continue
                        except Exception as move_error:
                            print(f"  ⚠ Kurtarılan dosya taşınamadı: {move_error}")
                    
                    # 2. Kurtarma başarısız, yedekle
                    backup_dir = temp_path.parent / "corrupted_backups"
                    backup_dir.mkdir(exist_ok=True)
                    backup_path = backup_dir / f"{temp_path.stem}_startup_backup_{int(time.time())}.db"
                    try:
                        import shutil
                        shutil.copy2(temp_path, backup_path)
                        print(f"  💾 Yedek alındı: {backup_path}")
                    except Exception as backup_error:
                        print(f"  ⚠ Yedekleme başarısız: {backup_error}")
                    
                    # 3. Bozuk dosyadan URL'leri çıkar ve cache'den kontrol et
                    # pcloud_path'ten daire bilgisini çıkar
                    path_parts = pcloud_path.split('/')
                    daire = path_parts[-2] if len(path_parts) >= 2 else ''
                    
                    # Bozuk dosyadan URL'leri çıkar
                    extracted_urls = self.extract_urls_from_corrupted_database(temp_path)
                    
                    # Cache'den bu dosyaya ait URL'leri bul
                    cache_urls = []
                    with self.url_cache_lock:
                        if pcloud_path in self.url_cache:
                            # Bu dosya için cache var
                            for url, in_db in self.url_cache[pcloud_path].items():
                                if in_db:  # Cache'de True olan URL'ler - bu dosyada var
                                    cache_urls.append(url)
                    
                    # Hem bozuk dosyadan hem de cache'den URL'leri birleştir
                    all_urls = set(extracted_urls) if extracted_urls else set()
                    all_urls.update(cache_urls)  # Cache'deki URL'leri de ekle
                    
                    if all_urls:
                        print(f"  📋 {len(extracted_urls) if extracted_urls else 0} URL dosyadan, {len(cache_urls)} URL cache'den tespit edildi")
                        
                        # Yeni dosya oluştur (önce)
                        new_path = self.get_temp_db_path(pcloud_path)
                        new_path.parent.mkdir(parents=True, exist_ok=True)
                        new_conn = sqlite3.connect(str(new_path), check_same_thread=False)
                        new_conn.execute("PRAGMA journal_mode=WAL")
                        new_conn.execute("PRAGMA synchronous=NORMAL")
                        self._create_tables(new_conn)
                        
                        # Yeni dosyada hangi URL'lerin olduğunu kontrol et
                        new_conn_cursor = new_conn.cursor()
                        existing_urls = set()
                        try:
                            new_conn_cursor.execute("SELECT url FROM decisions")
                            rows = new_conn_cursor.fetchall()
                            for row in rows:
                                if row and row[0]:
                                    existing_urls.add(row[0])
                        except:
                            pass
                        new_conn.close()
                        
                        # Yeni dosyada olmayan URL'leri yeniden indirme listesine ekle
                        added_count = 0
                        skipped_count = 0
                        for url in all_urls:
                            # URL'yi temizle
                            clean_url = url
                            base_url = f"{self.base_url}/"
                            if url.startswith(base_url):
                                clean_url = url[len(base_url):]
                            
                            # Yeni dosyada var mı kontrol et
                            if clean_url in existing_urls:
                                skipped_count += 1
                                # Cache'e kaydet (True) - bu dosya için
                                with self.url_cache_lock:
                                    if pcloud_path not in self.url_cache:
                                        self.url_cache[pcloud_path] = {}
                                    self.url_cache[pcloud_path][clean_url] = True
                                continue
                            
                            # Cache'den kontrol et - eğer cache'de bu dosya için True ise ama yeni dosyada yoksa, yeniden indirilmeli
                            # (Cache'de True olması, bu URL'nin bu dosyada olması gerektiğini gösterir)
                            with self.url_cache_lock:
                                if pcloud_path in self.url_cache and clean_url in self.url_cache[pcloud_path]:
                                    if self.url_cache[pcloud_path][clean_url]:
                                        # Cache'de True - bu dosyada olmalıydı ama yeni dosyada yok, yeniden indirilmeli
                                        pass
                            
                            failed_info = {
                                'url': clean_url if clean_url.startswith('getDokuman') else f"getDokuman?id={clean_url}",
                                'title': f"Yeniden indirilecek: {clean_url[:50]}",
                                'daire': daire,
                                'esasNo': '',
                                'kararNo': '',
                                'kararTarihi': '',
                                'durum': '',
                                'decision_data': None,
                                'needs_redownload': True
                            }
                            
                            if failed_info not in self.failed_save_decisions:
                                self.failed_save_decisions.append(failed_info)
                                added_count += 1
                        
                        if skipped_count > 0:
                            print(f"  ℹ️  {skipped_count} URL yeni dosyada zaten mevcut")
                        if added_count > 0:
                            print(f"  ✅ {added_count} URL yeniden indirme listesine eklendi")
                    elif extracted_urls:
                        # Sadece dosyadan URL'ler var, cache'den yok
                        print(f"  📋 {len(extracted_urls)} URL dosyadan tespit edildi")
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
                                'decision_data': None,
                                'needs_redownload': True
                            }
                            
                            if failed_info not in self.failed_save_decisions:
                                self.failed_save_decisions.append(failed_info)
                                added_count += 1
                        
                        if added_count > 0:
                            print(f"  ✅ {added_count} URL yeniden indirme listesine eklendi")
                    
                    # 4. Bozuk dosyayı sil (yeni dosya zaten oluşturuldu)
                    try:
                        temp_path.unlink()
                        print(f"  🔄 Bozuk dosya silindi")
                    except:
                        pass
                    
                    # corrupted_db_files listesine ekle
                    if pcloud_path not in self.corrupted_db_files:
                        self.corrupted_db_files.append(pcloud_path)
                    
                    print(f"  ✅ Yeni dosya oluşturuldu ve hazır")
                    repaired_count += 1
                    
            except Exception as e:
                with self.print_lock:
                    print(f"  ⚠ Kontrol hatası ({pcloud_path}): {e}")
                continue
        
        if corrupted_count > 0:
            print(f"\n📊 Bozuk dosya kontrolü tamamlandı:")
            print(f"   - Toplam bozuk dosya: {corrupted_count}")
            print(f"   - Kurtarılan: {recovered_count}")
            print(f"   - Onarılan (yeniden indirme listesine eklenen): {repaired_count}")
        else:
            print(f"  ✅ Tüm veritabanları sağlam")
        
        # Bozuk dosya kurtarma ve cache için checkpoint oluştur (eğer değişiklik varsa)
        if corrupted_count > 0 or len(self.corrupted_db_files) > 0:
            # Cache ve corrupted_db_files'i checkpoint'e kaydet
            # Query henüz set edilmemiş olabilir, bu yüzden sadece cache ve corrupted_db_files'i kaydediyoruz
            try:
                import json
                from pathlib import Path
                
                # Mevcut checkpoint'i yükle (varsa)
                checkpoint_name = f"checkpoint_startup.json"
                temp_checkpoint = Path(self.temp_dir) / "yargitay_checkpoints" / checkpoint_name
                temp_checkpoint.parent.mkdir(parents=True, exist_ok=True)
                
                checkpoint_data = {}
                if temp_checkpoint.exists():
                    try:
                        with open(temp_checkpoint, 'r', encoding='utf-8') as f:
                            checkpoint_data = json.load(f)
                    except:
                        pass
                
                # Cache ve corrupted_db_files'i güncelle
                with self.url_cache_lock:
                    checkpoint_data['url_cache'] = self.url_cache
                checkpoint_data['corrupted_db_files'] = self.corrupted_db_files
                
                # Geçici dizine yaz
                with open(temp_checkpoint, 'w', encoding='utf-8') as f:
                    json.dump(checkpoint_data, f, ensure_ascii=False, indent=2)
                
                # pCloud'a yükle
                if self.pcloud_enabled:
                    pcloud_checkpoint_path = f"{self.pcloud_checkpoint_path}/{checkpoint_name}"
                    with self.pcloud_client.pcloud_lock:
                        if self.pcloud_upload_file(temp_checkpoint, pcloud_checkpoint_path):
                            print(f"  ✅ Bozuk dosya kontrolü checkpoint'i pCloud'a yüklendi")
            except Exception as e:
                print(f"  ⚠ Bozuk dosya kontrolü checkpoint oluşturma hatası: {e}")
    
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
        for db_path_str, conn in self.db_manager.db_connections.items():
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
        
        self.db_manager.db_connections.clear()
        self.db_manager.db_locks.clear()
        
        # DatabaseManager'ın cleanup metodunu çağır
        self.db_manager.cleanup()
        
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
        
        # Önce checkpoint'ten cache'i yükle (yedekscript.py'deki gibi)
        if scraper.pcloud_enabled:
            print("\n🔄 Checkpoint'lerden cache yükleniyor...")
            scraper._load_cache_from_checkpoints()
        
        # İlk çalıştırmada bozuk dosya kontrolü ve onarımı
        scraper.check_and_repair_corrupted_databases()
        
        # Eğer cache boşsa, pCloud'dan veritabanlarını indir ve cache'i oluştur
        if scraper.pcloud_enabled:
            with scraper.url_cache_lock:
                cache_is_empty = len(scraper.url_cache) == 0
            
            if cache_is_empty:
                print("\n🔄 Cache boş, pCloud'dan veritabanları indiriliyor ve URL cache oluşturuluyor...")
                scraper.initialize_url_cache_from_pcloud()
                print("   ✓ URL cache oluşturuldu\n")
            else:
                print(f"   ✓ Cache mevcut ({len(scraper.url_cache)} veritabanı için cache yüklendi)\n")
        
        # Otomatik arama - "karar" kelimesi ile
        try:
            query = "karar"
            print("\n" + "=" * 50)
            print(f"🔍 Otomatik arama başlatılıyor: '{query}'...")
            print("=" * 50)
                
                # Arama yap
                counters = scraper.search(query)
                
                if not counters:
                    print("✗ Arama başarısız!")
                return
                
                total_count = counters.get('total', 0)
                print(f"📊 Toplam sonuç: {total_count:,}")
                
                # Checkpoint dosyası - pCloud'dan yükle
                checkpoint_name = f"checkpoint_{query}.json"
            temp_checkpoint = Path(scraper.temp_dir) / "yargitay_checkpoints" / checkpoint_name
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
                        # Geçersiz elemanları temizle (string olmalı)
                        original_corrupted_count = len(scraper.corrupted_db_files)
                            scraper.corrupted_db_files = [
                                item for item in scraper.corrupted_db_files
                            if isinstance(item, str) and item.strip()
                        ]
                        
                        # Cache'i yükle
                        loaded_cache = checkpoint.get('url_cache', {})
                        if isinstance(loaded_cache, dict):
                            with scraper.url_cache_lock:
                                scraper.url_cache = loaded_cache
                            print(f"  ✅ Cache yüklendi ({len(loaded_cache)} dosya için cache mevcut)")
                        else:
                            print(f"  ℹ️  Cache yüklenemedi (geçersiz format)")
                        
                        # Bozuk dosyalar için kurtarma denemesi
                        recovered_files = []  # if bloğundan önce tanımla
                        if len(scraper.corrupted_db_files) > 0:
                                print(f"\n🔧 {len(scraper.corrupted_db_files)} bozuk veritabanı dosyası tespit edildi, kurtarma deneniyor...")
                                for pcloud_path in scraper.corrupted_db_files[:]:  # Kopya al
                                    try:
                                        # Local dosyayı kontrol et
                                        temp_path = scraper.get_temp_db_path(pcloud_path)
                                        
                                        if temp_path.exists():
                                            # Dosya var, kurtarma dene
                                            recovered_db_path = scraper.recover_corrupted_database(temp_path, pcloud_path)
                                            
                                            if recovered_db_path and recovered_db_path.exists():
                                                # Kurtarma başarılı
                                                try:
                                                    import shutil
                                                    # Kurtarılan dosyayı orijinal isme taşı
                                                    original_path = scraper.get_temp_db_path(pcloud_path)
                                                    original_path.parent.mkdir(parents=True, exist_ok=True)
                                                    shutil.move(str(recovered_db_path), str(original_path))
                                                    
                                                    # Listeden çıkar
                                                    scraper.corrupted_db_files.remove(pcloud_path)
                                                    recovered_files.append(pcloud_path)
                                                    print(f"  ✅ Kurtarıldı: {pcloud_path}")
                                                except Exception as move_error:
                                                    # Taşıma başarısız, yedek al
                                                    backup_dir = temp_path.parent / "corrupted_backups"
                                                    backup_dir.mkdir(exist_ok=True)
                                                    backup_path = backup_dir / f"{temp_path.stem}_checkpoint_backup_{int(time.time())}.db"
                                                    try:
                                                        import shutil
                                                        shutil.copy2(temp_path, backup_path)
                                                        print(f"  💾 Yedek alındı: {backup_path}")
                                                    except:
                                                        pass
                                            else:
                                                # Kurtarma başarısız, yedek al ve URL'leri çıkar
                                                backup_dir = temp_path.parent / "corrupted_backups"
                                                backup_dir.mkdir(exist_ok=True)
                                                backup_path = backup_dir / f"{temp_path.stem}_checkpoint_backup_{int(time.time())}.db"
                                                try:
                                                    import shutil
                                                    shutil.copy2(temp_path, backup_path)
                                                    print(f"  💾 Kurtarma başarısız, yedek alındı: {backup_path}")
                                                    
                                                    # Bozuk dosyadan URL'leri çıkar
                                                    print(f"  🔍 Bozuk dosyadan URL'ler çıkarılıyor...")
                                                    extracted_urls = scraper.extract_urls_from_corrupted_database(temp_path)
                                                    
                                                    if extracted_urls:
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
                                                                'needs_redownload': True  # Yeniden indirme flag'i
                                                            }
                                                            
                                                            # Zaten listede yoksa ekle
                                                            if failed_info not in scraper.failed_save_decisions:
                                                                scraper.failed_save_decisions.append(failed_info)
                                                                added_count += 1
                                                        
                                                        if added_count > 0:
                                                            print(f"  ✅ {added_count} URL yeniden indirme listesine eklendi")
                                                    else:
                                                        print(f"  ⚠ Bozuk dosyadan URL çıkarılamadı")
                                                except Exception as backup_error:
                                                    print(f"  ⚠ Yedekleme hatası: {backup_error}")
                                        else:
                                            # Local dosya yok, pCloud'dan kontrol et (ama indirme)
                                            # pCloud'dan dosya var mı kontrol et
                                            if scraper.pcloud_enabled and scraper.pcloud_auth_token:
                                                try:
                                                    path_parts = pcloud_path.split('/')
                                                    file_name = path_parts[-1]
                                                    folder_path = '/'.join(path_parts[:-1])
                                                    
                                                    folder_id = scraper.pcloud_ensure_folder(folder_path)
                                                    if folder_id:
                                                        response = requests.get(
                                                            f"{scraper.pcloud_api_url}/listfolder",
                                                            params={
                                                                'auth': scraper.pcloud_auth_token,
                                                                'folderid': folder_id
                                                            },
                                                            timeout=30
                                                        )
                                                        
                                                        if response.status_code == 200:
                                                            data = response.json()
                                                            if data.get('result') == 0:
                                                                contents = data.get('metadata', {}).get('contents', [])
                                                                file_found = any(
                                                                    item.get('name') == file_name and item.get('isfolder', 0) == 0
                                                                    for item in contents
                                                                )
                                                                
                                                                if not file_found:
                                                                    # pCloud'da da yok, listeden çıkar
                                                                    scraper.corrupted_db_files.remove(pcloud_path)
                                                                    print(f"  ⏭️  Dosya pCloud'da yok, listeden çıkarıldı: {pcloud_path}")
                                                except:
                                                    pass
                                    except Exception as recovery_error:
                                        print(f"  ⚠ Kurtarma hatası ({pcloud_path}): {recovery_error}")
                            
                        if len(recovered_files) > 0:
                            print(f"  ✅ {len(recovered_files)} dosya kurtarıldı")
                        remaining_corrupted = len(scraper.corrupted_db_files)
                        if remaining_corrupted > 0:
                            print(f"  ⚠ {remaining_corrupted} dosya hala bozuk (yedek alındı)")
                        
                            print(f"\n📌 Checkpoint bulundu: Sayfa {start_page}'den devam ediliyor")
                            print(f"   - Önceki işlem: {total_processed} karar işlendi, {total_saved[0]} karar kaydedildi")
                        print(f"   - DEBUG: start_page değişkeni = {start_page}")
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
                print(f"  ℹ️  Checkpoint dosyası bulunamadı, yeni başlangıç yapılıyor")
            
            # ✅ LOG: Checkpoint yüklendikten sonra ana döngüye geçiş
            print(f"\n🔄 Ana döngüye geçiliyor... (Sayfa {start_page})")
            print(f"   - DEBUG: start_page değişkeni döngüye geçmeden önce = {start_page}")
            
            # Sonuçları al ve indir (checkpoint'ten devam et)
            print(f"\n📥 Sonuçlar alınıyor... (Sayfa {start_page}'den başlanıyor)")
            page = start_page
            print(f"   - DEBUG: page değişkeni = {page}")
            page_size = 10
            max_results = None  # Limit yok
            empty_page_count = 0  # Üst üste boş sayfa sayacı
            last_save_time = time.time()  # Son toplu kayıt zamanı
            
            # Checkpoint bilgilerini güncelle
            scraper.current_query = query
            scraper.current_page = page
            scraper.current_total_saved = total_saved[0]
            scraper.current_total_processed = total_processed
            
            # ✅ LOG: Ana döngü başlıyor
            print(f"✅ Ana döngü başlatıldı (Sayfa {page}, İşlenen: {total_processed}, Kaydedilen: {total_saved[0]})")
            
            while max_results is None or total_processed < max_results:
                # ✅ LOG: Her sayfa başlangıcında
                print(f"  🔄 Sayfa {page} işleniyor...")
                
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
                # Önce mevcut olanları filtrele (sadece cache kontrolü - hızlı)
                print(f"  🔍 {len(page_results)} karar cache'den kontrol ediliyor...")
                results_to_download = []
                for r in page_results:
                    if max_results and total_processed >= max_results:
                        break
                    # Sadece cache kontrolü (hızlı)
                    original_url = r['url']
                    url_exists = scraper.check_url_in_db(original_url, result_dict=r)
                    if not url_exists:
                        results_to_download.append(r)
                    else:
                        # Debug: URL neden atlandı? - İlk 5 atlamayı detaylı logla
                        daire = r.get('daire', 'YOK')
                        # URL formatını göster
                        base_url = f"{scraper.base_url}/"
                        clean_url = original_url[len(base_url):] if original_url.startswith(base_url) else original_url
                        
                        # pcloud_path'i hesapla ve cache'te var mı kontrol et
                        try:
                            temp_decision_data = {'metadata': {'daire': daire}}
                            pcloud_path = scraper.get_pcloud_path(temp_decision_data)
                            with scraper.url_cache_lock:
                                cache_info = f"pcloud_path: {pcloud_path.split('/')[-2] if '/' in pcloud_path else 'N/A'}, cache'te: {pcloud_path in scraper.url_cache}, URL cache'te: {clean_url in scraper.url_cache.get(pcloud_path, {})}"
                        except:
                            cache_info = "pcloud_path hesaplanamadı"
                        
                        print(f"  ⏭️  Zaten mevcut (cache): {r['title'][:50]}... (Daire: {daire}, URL: {clean_url[:60]}...)")
                        total_processed += 1
                
                # Paralel indirme
                if results_to_download:
                    print(f"  🔄 {len(results_to_download)} karar paralel indiriliyor (2 işçi ile)...")
                    with ThreadPoolExecutor(max_workers=scraper.download_workers) as executor:
                        future_map = {executor.submit(scraper.get_decision_detail, r['url']): r 
                                     for r in results_to_download}
                        
                        # as_completed ile hangi iş biterse onu işle
                        completed_count = 0
                        for fut in as_completed(future_map):
                            result = future_map[fut]
                            completed_count += 1
                            
                            try:
                                decision_detail = fut.result()  # Zaten tamamlanmış, hızlı
                            except Exception as e:
                                print(f"  ✗ İndirme hatası: {e}")
                                total_processed += 1
                                continue
                            
                            # None döndüyse (captcha veya hata) - skipped_decisions listesine ekle
                            if not decision_detail:
                                skipped_info = {
                                    'url': result['url'],
                                    'title': result.get('title', ''),
                                    'daire': result.get('daire', ''),
                                    'esasNo': result.get('esasNo', ''),
                                    'kararNo': result.get('kararNo', ''),
                                    'kararTarihi': result.get('kararTarihi', ''),
                                    'durum': result.get('durum', ''),
                                    'karar_id': None,
                                    'reason': 'Karar alınamadı (None döndü)'
                                }
                                scraper.skipped_decisions.append(skipped_info)
                                print(f"  ⚠ Karar alınamadı: {result['title'][:50]}... (Atlanan kararlar listesine eklendi: {len(scraper.skipped_decisions)})")
                                total_processed += 1
                                continue
                            
                            # Captcha hatası kontrolü - atlanan karar mı?
                            if isinstance(decision_detail, dict) and decision_detail.get('skipped'):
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
                                total_processed += 1
                                continue
                            
                            # Metadata'yı güncelle
                            decision_detail['metadata'].update({
                                'daire': result.get('daire', ''),
                                'esasNo': result.get('esasNo', ''),
                                'kararNo': result.get('kararNo', ''),
                                'kararTarihi': result.get('kararTarihi', ''),
                                'durum': result.get('durum', '')
                            })
                            
                            # Queue'ya ekle
                            scraper.pending_saves.append((decision_detail, result['url']))
                            
                            # Queue 50 elemana ulaştıysa kaydet (bellek kontrolü)
                            if len(scraper.pending_saves) >= 50:
                                batch_items = scraper.pending_saves[:]
                                scraper.pending_saves.clear()
                                saved_in_batch = scraper.save_pending_batch(batch_items, total_saved=total_saved)
                                if saved_in_batch > 0:
                                    elapsed_time = time.time() - last_save_time
                                    last_save_time = time.time()
                                    print(f"  💾 {saved_in_batch} karar toplu kaydedildi (queue limiti: 50, önceki kayıttan itibaren: {elapsed_time:.1f} sn)")
                            
                            print(f"  ✓ [{completed_count}/{len(results_to_download)}] İndirildi (queue'da: {len(scraper.pending_saves)})")
                            total_processed += 1
                
                # Checkpoint bilgilerini güncelle (checkpoint oluşturma pCloud'a yükleme sonrası yapılacak)
                scraper.current_page = page
                scraper.current_total_saved = total_saved[0]
                scraper.current_total_processed = total_processed
                
                # Son sayfa kontrolü
                if len(page_results) < page_size:
                    break
                
                page += 1
            
            # Final checkpoint bilgilerini güncelle (checkpoint oluşturma cleanup sırasında pCloud'a yükleme sonrası yapılacak)
            scraper.current_page = page
            scraper.current_total_saved = total_saved[0] if isinstance(total_saved, list) else total_saved
            scraper.current_total_processed = total_processed
            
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
                last_save_time = time.time()  # Son toplu kayıt zamanı
                
                # Checkpoint bilgilerini güncelle
                scraper.current_query = query
                scraper.current_page = page
                scraper.current_total_saved = total_saved[0]
                scraper.current_total_processed = total_processed
                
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
                    # Önce mevcut olanları filtrele (sadece cache kontrolü - hızlı)
                    print(f"  🔍 {len(page_results)} karar cache'den kontrol ediliyor...")
                    results_to_download = []
                    for r in page_results:
                        if max_results and total_processed >= max_results:
                            break
                        # Sadece cache kontrolü (hızlı)
                        if not scraper.check_url_in_db(r['url'], result_dict=r):
                            results_to_download.append(r)
                        else:
                            print(f"  ⏭️  Zaten mevcut (cache): {r['title'][:50]}...")
                            total_processed += 1
                    
                    # Paralel indirme
                    if results_to_download:
                        print(f"  🔄 {len(results_to_download)} karar paralel indiriliyor (5 işçi ile)...")
                        with ThreadPoolExecutor(max_workers=scraper.download_workers) as executor:
                            future_map = {executor.submit(scraper.get_decision_detail, r['url']): r 
                                         for r in results_to_download}
                            
                            # as_completed ile hangi iş biterse onu işle
                            completed_count = 0
                            for fut in as_completed(future_map):
                                result = future_map[fut]
                                completed_count += 1
                                
                                try:
                                    decision_detail = fut.result()  # Zaten tamamlanmış, hızlı
                                except Exception as e:
                                    print(f"  ✗ İndirme hatası: {e}")
                                    total_processed += 1
                                    continue
                                
                                # None döndüyse (captcha veya hata) - skipped_decisions listesine ekle
                            if not decision_detail:
                                    skipped_info = {
                                        'url': result['url'],
                                        'title': result.get('title', ''),
                                        'daire': result.get('daire', ''),
                                        'esasNo': result.get('esasNo', ''),
                                        'kararNo': result.get('kararNo', ''),
                                        'kararTarihi': result.get('kararTarihi', ''),
                                        'durum': result.get('durum', ''),
                                        'karar_id': None,
                                        'reason': 'Karar alınamadı (None döndü)'
                                    }
                                    scraper.skipped_decisions.append(skipped_info)
                                    print(f"  ⚠ Karar alınamadı: {result['title'][:50]}... (Atlanan kararlar listesine eklendi: {len(scraper.skipped_decisions)})")
                                total_processed += 1
                                continue
                        
                        # Captcha hatası kontrolü - atlanan karar mı?
                            if isinstance(decision_detail, dict) and decision_detail.get('skipped'):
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
                                total_processed += 1
                                continue
                        
                            # Metadata'yı güncelle
                            decision_detail['metadata'].update({
                                'daire': result.get('daire', ''),
                                'esasNo': result.get('esasNo', ''),
                                'kararNo': result.get('kararNo', ''),
                                'kararTarihi': result.get('kararTarihi', ''),
                                'durum': result.get('durum', '')
                            })
                            
                            # Queue'ya ekle
                            scraper.pending_saves.append((decision_detail, result['url']))
                            
                            # Queue 50 elemana ulaştıysa kaydet (bellek kontrolü)
                            if len(scraper.pending_saves) >= 50:
                                batch_items = scraper.pending_saves[:]
                                scraper.pending_saves.clear()
                                saved_in_batch = scraper.save_pending_batch(batch_items, total_saved=total_saved)
                                if saved_in_batch > 0:
                                        elapsed_time = time.time() - last_save_time
                                        last_save_time = time.time()
                                        print(f"  💾 {saved_in_batch} karar toplu kaydedildi (queue limiti: 50, önceki kayıttan itibaren: {elapsed_time:.1f} sn)")
                                
                                print(f"  ✓ [{completed_count}/{len(results_to_download)}] İndirildi (queue'da: {len(scraper.pending_saves)})")
                        total_processed += 1
                    
                    # Checkpoint bilgilerini güncelle (checkpoint oluşturma pCloud'a yükleme sonrası yapılacak)
                    scraper.current_page = page
                    scraper.current_total_saved = total_saved[0]
                    scraper.current_total_processed = total_processed
                    
                    # Son sayfa kontrolü
                    if len(page_results) < page_size:
                        break
                    
                    page += 1
                
                # Final checkpoint bilgilerini güncelle (checkpoint oluşturma cleanup sırasında pCloud'a yükleme sonrası yapılacak)
                scraper.current_page = page
                scraper.current_total_saved = total_saved[0] if isinstance(total_saved, list) else total_saved
                scraper.current_total_processed = total_processed
                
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
                batch_items = scraper.pending_saves[:]
                scraper.pending_saves.clear()
                saved_count = scraper.save_pending_batch(batch_items)
                print(f"  ✓ {saved_count} karar kaydedildi")
            
            # Önce kalan kararları pCloud'a yükle
            if len(scraper.dirty_databases) > 0 and scraper.pcloud_enabled:
                scraper.upload_dirty_databases()
                # upload_dirty_databases içinde checkpoint pCloud'a yüklenecek
            
            # Checkpoint kaydet (KeyboardInterrupt durumunda) - önce locale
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
                        'corrupted_db_files': scraper.corrupted_db_files,
                        'url_cache': scraper.url_cache  # Cache'i kaydet
                    }
                    checkpoint_name = f"checkpoint_{query}.json"
                    temp_checkpoint = Path(scraper.temp_dir) / "yargitay_checkpoints" / checkpoint_name
                    temp_checkpoint.parent.mkdir(parents=True, exist_ok=True)
                    with open(temp_checkpoint, 'w', encoding='utf-8') as f:
                        json.dump(checkpoint_data, f, ensure_ascii=False, indent=2)
                    
                    # pCloud'a yükle (kararlar yüklendiyse upload_dirty_databases içinde yüklenecek, yoksa burada yükle)
                    if scraper.pcloud_enabled:
                        if len(scraper.dirty_databases) == 0:
                            # Karar yok, direkt checkpoint'i yükle
                        pcloud_checkpoint_path = f"{scraper.pcloud_checkpoint_path}/{checkpoint_name}"
                            with scraper.pcloud_client.pcloud_lock:
                                scraper.pcloud_client.upload_file(temp_checkpoint, pcloud_checkpoint_path)
                                print(f"  ✅ Checkpoint pCloud'a yüklendi: {checkpoint_name}")
                        # Eğer dirty_databases varsa, upload_dirty_databases içinde checkpoint yüklenecek
            except Exception as e:
                print(f"  ⚠ Checkpoint kayıt hatası: {e}")
        finally:
            # Queue'daki kalan kararları kaydet
            if len(scraper.pending_saves) > 0:
                print(f"\n💾 Queue'daki kalan {len(scraper.pending_saves)} karar kaydediliyor...")
                batch_items = scraper.pending_saves[:]
                scraper.pending_saves.clear()
                saved_count = scraper.save_pending_batch(batch_items)
                print(f"  ✓ {saved_count} karar kaydedildi")
            
            # Önce kalan kararları pCloud'a yükle
            if len(scraper.dirty_databases) > 0 and scraper.pcloud_enabled:
                scraper.upload_dirty_databases()
                # upload_dirty_databases içinde checkpoint pCloud'a yüklenecek
            
            # Checkpoint kaydet (normal sonlandırma durumunda) - önce locale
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
                        'corrupted_db_files': scraper.corrupted_db_files,
                        'url_cache': scraper.url_cache  # Cache'i kaydet
                    }
                    checkpoint_name = f"checkpoint_{query}.json"
                    temp_checkpoint = Path(scraper.temp_dir) / "yargitay_checkpoints" / checkpoint_name
                    temp_checkpoint.parent.mkdir(parents=True, exist_ok=True)
                    with open(temp_checkpoint, 'w', encoding='utf-8') as f:
                        json.dump(checkpoint_data, f, ensure_ascii=False, indent=2)
                    
                    # pCloud'a yükle (sadece kararlar yüklendiyse)
                    if scraper.pcloud_enabled and len(scraper.dirty_databases) == 0:
                        # Tüm kararlar yüklendi, checkpoint'i de yükle
                        pcloud_checkpoint_path = f"{scraper.pcloud_checkpoint_path}/{checkpoint_name}"
                        with scraper.pcloud_client.pcloud_lock:
                            scraper.pcloud_client.upload_file(temp_checkpoint, pcloud_checkpoint_path)
            except Exception as e:
                pass  # Checkpoint kayıt hatası sessizce geç
            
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

