"""
Bozuk SQLite veritabanı dosyalarını tespit et ve düzelt
- Tüm decisions.db dosyalarını tarar
- Integrity check yapar
- FTS5 tablosunu kontrol eder
- Bozuk dosyaları düzeltmeyi dener (WAL checkpoint, dump/restore)
"""
import sqlite3
import subprocess
import shutil
from pathlib import Path
import os
import sys
from datetime import datetime
from typing import Tuple, List

# Windows terminal encoding sorununu çöz
if sys.platform == 'win32':
    import io
    sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding='utf-8', errors='replace')
    sys.stderr = io.TextIOWrapper(sys.stderr.buffer, encoding='utf-8', errors='replace')

import tempfile

# İstinaf için temp dizindeki pCloud veritabanları
temp_dir = tempfile.gettempdir()
DB_BASE_PATH = Path(temp_dir) / "istinaf_pcloud"

def check_database_integrity(db_path: Path) -> Tuple[bool, str]:
    """Veritabanı bütünlüğünü kontrol et"""
    try:
        conn = sqlite3.connect(str(db_path), timeout=5.0)
        cursor = conn.cursor()
        
        # Quick check (hızlı)
        cursor.execute("PRAGMA quick_check;")
        quick_result = cursor.fetchone()
        
        if quick_result and quick_result[0] != 'ok':
            conn.close()
            return False, f"Quick check başarısız: {quick_result[0]}"
        
        # Integrity check (detaylı)
        cursor.execute("PRAGMA integrity_check;")
        integrity_result = cursor.fetchone()
        
        conn.close()
        
        if integrity_result and integrity_result[0] != 'ok':
            return False, f"Integrity check başarısız: {integrity_result[0]}"
        
        return True, "OK"
    except sqlite3.DatabaseError as e:
        return False, f"Veritabanı hatası: {e}"
    except Exception as e:
        return False, f"Kontrol hatası: {e}"

def check_fts5_table(db_path: Path) -> Tuple[bool, str]:
    """FTS5 tablosunu kontrol et"""
    try:
        conn = sqlite3.connect(str(db_path), timeout=5.0)
        cursor = conn.cursor()
        
        # FTS5 tablosu var mı?
        cursor.execute("SELECT name FROM sqlite_master WHERE type='table' AND name='decisions_fts'")
        if not cursor.fetchone():
            conn.close()
            return True, "FTS5 tablosu yok (normal)"
        
        # FTS5 tablosunu test et
        try:
            cursor.execute("SELECT COUNT(*) FROM decisions_fts LIMIT 1")
            cursor.fetchone()
            conn.close()
            return True, "FTS5 çalışıyor"
        except (sqlite3.OperationalError, sqlite3.DatabaseError) as e:
            conn.close()
            return False, f"FTS5 tablosu bozuk: {e}"
    except Exception as e:
        return False, f"FTS5 kontrol hatası: {e}"

def repair_database(db_path: Path) -> Tuple[bool, str]:
    """Bozuk veritabanını düzeltmeyi dene"""
    print(f"  🔧 Düzeltme deneniyor: {db_path.name}...")
    
    # 1. WAL checkpoint yap
    try:
        conn = sqlite3.connect(str(db_path), timeout=10.0)
        cursor = conn.cursor()
        cursor.execute("PRAGMA wal_checkpoint(TRUNCATE);")
        conn.commit()
        conn.close()
        print(f"     ✓ WAL checkpoint yapıldı")
    except Exception as e:
        print(f"     ⚠ WAL checkpoint başarısız: {e}")
    
    # 2. Integrity check tekrar yap
    is_ok, msg = check_database_integrity(db_path)
    if is_ok:
        # FTS5'i kontrol et
        fts_ok, fts_msg = check_fts5_table(db_path)
        if fts_ok:
            return True, "Düzeltildi (WAL checkpoint ile)"
        else:
            # FTS5 bozuk, yeniden oluşturmayı dene
            return repair_fts5(db_path)
    else:
        # Hala bozuk, dump/restore dene
        return repair_with_dump_restore(db_path)

def repair_fts5(db_path: Path) -> Tuple[bool, str]:
    """FTS5 tablosunu yeniden oluştur"""
    try:
        conn = sqlite3.connect(str(db_path), timeout=10.0)
        cursor = conn.cursor()
        
        # Trigger'ları ve FTS5 tablosunu sil
        cursor.execute("DROP TRIGGER IF EXISTS decisions_ai")
        cursor.execute("DROP TRIGGER IF EXISTS decisions_au")
        cursor.execute("DROP TRIGGER IF EXISTS decisions_ad")
        cursor.execute("DROP TABLE IF EXISTS decisions_fts")
        conn.commit()
        
        # FTS5 tablosunu yeniden oluştur
        cursor.execute("""
            CREATE VIRTUAL TABLE decisions_fts USING fts5(
                title,
                content,
                content=decisions,
                content_rowid=id,
                tokenize='unicode61'
            )
        """)
        conn.commit()
        
        # Test et
        cursor.execute("SELECT COUNT(*) FROM decisions_fts LIMIT 1")
        cursor.fetchone()
        
        # Trigger'ları oluştur
        cursor.execute("""
            CREATE TRIGGER IF NOT EXISTS decisions_ai AFTER INSERT ON decisions BEGIN
                INSERT INTO decisions_fts(rowid, title, content) 
                VALUES (new.id, new.title, new.content);
            END
        """)
        cursor.execute("""
            CREATE TRIGGER IF NOT EXISTS decisions_au AFTER UPDATE ON decisions BEGIN
                UPDATE decisions_fts 
                SET title = new.title, content = new.content 
                WHERE rowid = new.id;
            END
        """)
        conn.commit()
        
        # Son test
        cursor.execute("SELECT COUNT(*) FROM decisions_fts LIMIT 1")
        cursor.fetchone()
        
        conn.close()
        return True, "FTS5 yeniden oluşturuldu"
    except Exception as e:
        try:
            conn.close()
        except:
            pass
        return False, f"FTS5 düzeltme başarısız: {e}"

def repair_with_dump_restore(db_path: Path) -> Tuple[bool, str]:
    """Dump/restore ile düzeltmeyi dene (Python sqlite3 kullanarak)"""
    print(f"  🔧 Dump/restore deneniyor: {db_path.name}...")
    
    # Yedek al
    backup_path = db_path.with_suffix('.db.backup')
    if not backup_path.exists():
        try:
            shutil.copy2(db_path, backup_path)
            print(f"     ✓ Yedek oluşturuldu: {backup_path.name}")
        except Exception as e:
            return False, f"Yedek oluşturulamadı: {e}"
    
    # Python ile dump yap
    dump_sql = []
    try:
        # Eski veritabanından verileri oku
        old_conn = sqlite3.connect(str(db_path), timeout=30.0)
        old_conn.row_factory = sqlite3.Row
        old_cursor = old_conn.cursor()
        
        # Tablo yapısını al
        old_cursor.execute("SELECT sql FROM sqlite_master WHERE type='table' AND name='decisions'")
        table_sql = old_cursor.fetchone()
        if table_sql and table_sql[0]:
            dump_sql.append(table_sql[0] + ";")
        
        # Verileri al
        old_cursor.execute("SELECT * FROM decisions")
        rows = old_cursor.fetchall()
        
        if rows:
            # INSERT statement'ları oluştur
            old_cursor.execute("PRAGMA table_info(decisions)")
            columns = [col[1] for col in old_cursor.fetchall()]
            
            for row in rows:
                values = []
                for col in columns:
                    val = row[col]
                    if val is None:
                        values.append("NULL")
                    elif isinstance(val, str):
                        # SQL injection'dan kaçın
                        val = val.replace("'", "''")
                        values.append(f"'{val}'")
                    elif isinstance(val, (int, float)):
                        values.append(str(val))
                    else:
                        val = str(val).replace("'", "''")
                        values.append(f"'{val}'")
                
                dump_sql.append(f"INSERT INTO decisions ({','.join(columns)}) VALUES ({','.join(values)});")
        
        old_conn.close()
        
        if not dump_sql:
            return False, "Veritabanı boş veya okunamadı"
        
        print(f"     ✓ Dump oluşturuldu ({len(rows)} kayıt)")
    except Exception as e:
        return False, f"Dump hatası: {e}"
    
    # Yeni dosya oluştur
    temp_db = db_path.with_suffix('.db.temp')
    if temp_db.exists():
        try:
            temp_db.unlink()
        except:
            pass
    
    # Restore yap (Python ile)
    try:
        new_conn = sqlite3.connect(str(temp_db), timeout=30.0)
        new_cursor = new_conn.cursor()
        
        # SQL'leri çalıştır
        for sql in dump_sql:
            try:
                new_cursor.execute(sql)
            except Exception as e:
                # Bazı SQL'ler başarısız olabilir (örneğin zaten var olan tablo), devam et
                pass
        
        new_conn.commit()
        
        # FTS5 tablosunu oluştur (eğer decisions tablosu varsa)
        try:
            new_cursor.execute("SELECT COUNT(*) FROM decisions")
            if new_cursor.fetchone()[0] > 0:
                # FTS5 tablosunu oluştur
                new_cursor.execute("""
                    CREATE VIRTUAL TABLE IF NOT EXISTS decisions_fts USING fts5(
                        title,
                        content,
                        content=decisions,
                        content_rowid=id,
                        tokenize='unicode61'
                    )
                """)
                new_conn.commit()
                
                # Mevcut verileri FTS5'e ekle
                new_cursor.execute("SELECT id, title, content FROM decisions")
                for row in new_cursor.fetchall():
                    try:
                        new_cursor.execute("""
                            INSERT INTO decisions_fts(rowid, title, content) 
                            VALUES (?, ?, ?)
                        """, (row[0], row[1] or '', row[2] or ''))
                    except:
                        pass
                
                # Trigger'ları oluştur
                new_cursor.execute("""
                    CREATE TRIGGER IF NOT EXISTS decisions_ai AFTER INSERT ON decisions BEGIN
                        INSERT INTO decisions_fts(rowid, title, content) 
                        VALUES (new.id, new.title, new.content);
                    END
                """)
                new_cursor.execute("""
                    CREATE TRIGGER IF NOT EXISTS decisions_au AFTER UPDATE ON decisions BEGIN
                        UPDATE decisions_fts 
                        SET title = new.title, content = new.content 
                        WHERE rowid = new.id;
                    END
                """)
                new_conn.commit()
        except Exception as e:
            # FTS5 oluşturulamazsa devam et
            pass
        
        new_conn.close()
        
        print(f"     ✓ Restore yapıldı")
    except Exception as e:
        if temp_db.exists():
            try:
                temp_db.unlink()
            except:
                pass
        return False, f"Restore hatası: {e}"
    
    # Yeni dosyayı kontrol et
    is_ok, msg = check_database_integrity(temp_db)
    if not is_ok:
        if temp_db.exists():
            try:
                temp_db.unlink()
            except:
                pass
        return False, f"Yeni dosya da bozuk: {msg}"
    
    # Eski dosyayı değiştir
    try:
        # WAL dosyalarını sil
        wal_file = db_path.with_suffix('.db-wal')
        shm_file = db_path.with_suffix('.db-shm')
        if wal_file.exists():
            try:
                wal_file.unlink()
            except:
                pass
        if shm_file.exists():
            try:
                shm_file.unlink()
            except:
                pass
        
        # Eski dosyayı sil
        db_path.unlink()
        
        # Yeni dosyayı taşı
        temp_db.rename(db_path)
        
        print(f"     ✓ Veritabanı dosyası değiştirildi")
        return True, "Dump/restore ile düzeltildi"
    except Exception as e:
        return False, f"Dosya değiştirme hatası: {e}"

def recreate_database(db_path: Path) -> Tuple[bool, str]:
    """Bozuk veritabanını silip yeniden oluştur (verileri kurtarmaya çalış)"""
    print(f"  🔄 Yeniden oluşturuluyor: {db_path.name}...")
    
    # Yedek al
    backup_path = db_path.with_suffix('.db.backup')
    if not backup_path.exists():
        try:
            shutil.copy2(db_path, backup_path)
            print(f"     ✓ Yedek oluşturuldu: {backup_path.name}")
        except Exception as e:
            return False, f"Yedek oluşturulamadı: {e}"
    
    # Verileri kurtarmaya çalış (opsiyonel - başarısız olsa bile devam et)
    recovered_data = []
    try:
        old_conn = sqlite3.connect(str(db_path), timeout=10.0)
        old_cursor = old_conn.cursor()
        
        # Verileri okumayı dene
        try:
            old_cursor.execute("SELECT * FROM decisions")
            rows = old_cursor.fetchall()
            if rows:
                # Column isimlerini al
                old_cursor.execute("PRAGMA table_info(decisions)")
                columns = [col[1] for col in old_cursor.fetchall()]
                
                for row in rows:
                    row_dict = {}
                    for i, col in enumerate(columns):
                        row_dict[col] = row[i]
                    recovered_data.append(row_dict)
                
                print(f"     ✓ {len(recovered_data)} kayıt kurtarıldı")
            else:
                print(f"     ⚠ Veritabanı boş")
        except Exception as e:
            print(f"     ⚠ Veri kurtarma başarısız (devam ediliyor): {e}")
        
        old_conn.close()
    except Exception as e:
        print(f"     ⚠ Veritabanı okunamadı, boş dosya oluşturulacak: {e}")
    
    # WAL dosyalarını sil
    wal_file = db_path.with_suffix('.db-wal')
    shm_file = db_path.with_suffix('.db-shm')
    if wal_file.exists():
        try:
            wal_file.unlink()
        except:
            pass
    if shm_file.exists():
        try:
            shm_file.unlink()
        except:
            pass
    
    # Eski dosyayı sil (birkaç kez dene - dosya kilitli olabilir)
    import time
    deleted = False
    
    # Önce WAL ve SHM dosyalarını sil (bunlar kilitlenmeye neden olabilir)
    wal_file = db_path.with_suffix('.db-wal')
    shm_file = db_path.with_suffix('.db-shm')
    if wal_file.exists():
        try:
            wal_file.unlink()
        except:
            pass
    if shm_file.exists():
        try:
            shm_file.unlink()
        except:
            pass
    
    for attempt in range(10):  # 10 deneme yap
        try:
            # Önce dosyayı kapatmayı dene (eğer açıksa)
            try:
                test_conn = sqlite3.connect(str(db_path), timeout=0.5)
                test_conn.close()
            except:
                pass
            
            # Dosyayı read-only yap, sonra sil
            try:
                import os
                os.chmod(db_path, 0o777)  # Windows'ta çalışmayabilir ama deneyelim
            except:
                pass
            
            db_path.unlink()
            print(f"     ✓ Eski dosya silindi")
            deleted = True
            break
        except PermissionError as e:
            if attempt < 9:
                wait_time = min(2 + attempt, 5)  # 2, 3, 4, 5, 5... saniye bekle
                print(f"     ⚠ Dosya kilitli, {attempt + 1}. deneme ({wait_time} saniye bekleniyor)...")
                time.sleep(wait_time)
            else:
                # Son denemede, dosyayı yeniden adlandırmayı dene
                try:
                    backup_name = db_path.with_suffix('.db.corrupted')
                    db_path.rename(backup_name)
                    print(f"     ✓ Dosya yeniden adlandırıldı: {backup_name.name}")
                    deleted = True
                    break
                except Exception as rename_error:
                    return False, f"Eski dosya silinemedi (dosya kilitli, istinaf.py çalışıyor olabilir): {e}"
        except Exception as e:
            if attempt < 9:
                wait_time = min(2 + attempt, 5)
                print(f"     ⚠ Hata, {attempt + 1}. deneme ({wait_time} saniye bekleniyor): {e}")
                time.sleep(wait_time)
            else:
                return False, f"Eski dosya silinemedi: {e}"
    
    if not deleted:
        return False, "Eski dosya silinemedi (10 deneme başarısız)"
    
    # Yeni dosya oluştur
    try:
        new_conn = sqlite3.connect(str(db_path), timeout=10.0)
        new_cursor = new_conn.cursor()
        
        # Ana tablo
        new_cursor.execute("""
            CREATE TABLE decisions (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                title TEXT NOT NULL,
                url TEXT UNIQUE NOT NULL,
                content TEXT,
                metadata_json TEXT,
                legislation_json TEXT,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        
        # İndeksler
        new_cursor.execute("CREATE INDEX idx_url ON decisions(url)")
        new_cursor.execute("CREATE INDEX idx_created_at ON decisions(created_at)")
        
        # FTS5 tablosu
        try:
            new_cursor.execute("""
                CREATE VIRTUAL TABLE decisions_fts USING fts5(
                    title,
                    content,
                    content=decisions,
                    content_rowid=id,
                    tokenize='unicode61'
                )
            """)
            
            # Trigger'lar
            new_cursor.execute("""
                CREATE TRIGGER decisions_ai AFTER INSERT ON decisions BEGIN
                    INSERT INTO decisions_fts(rowid, title, content) 
                    VALUES (new.id, new.title, new.content);
                END
            """)
            new_cursor.execute("""
                CREATE TRIGGER decisions_au AFTER UPDATE ON decisions BEGIN
                    UPDATE decisions_fts 
                    SET title = new.title, content = new.content 
                    WHERE rowid = new.id;
                END
            """)
        except Exception as e:
            print(f"     ⚠ FTS5 oluşturulamadı: {e}")
        
        new_conn.commit()
        
        # Kurtarılan verileri ekle
        if recovered_data:
            for row_data in recovered_data:
                try:
                    new_cursor.execute("""
                        INSERT INTO decisions (title, url, content, metadata_json, legislation_json, created_at)
                        VALUES (?, ?, ?, ?, ?, ?)
                    """, (
                        row_data.get('title', ''),
                        row_data.get('url', ''),
                        row_data.get('content', ''),
                        row_data.get('metadata_json', ''),
                        row_data.get('legislation_json', ''),
                        row_data.get('created_at', None)
                    ))
                except:
                    # Duplicate veya diğer hatalar - atla
                    pass
            
            new_conn.commit()
            print(f"     ✓ {len(recovered_data)} kayıt geri yüklendi")
        
        new_conn.close()
        
        # Kontrol et
        is_ok, msg = check_database_integrity(db_path)
        if is_ok:
            return True, f"Yeniden oluşturuldu ({len(recovered_data)} kayıt kurtarıldı)"
        else:
            return False, f"Yeni dosya da bozuk: {msg}"
    except Exception as e:
        return False, f"Yeniden oluşturma hatası: {e}"

def extract_urls_from_corrupted_database(corrupted_path: Path) -> List[str]:
    """Bozuk veritabanından URL'leri çıkar"""
    urls = []
    
    try:
        # 1. SQLite .dump komutu ile URL'leri çıkar
        try:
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
                with open(dump_file_path, 'r', encoding='utf-8') as f:
                    dump_content = f.read()
                    
                    # INSERT INTO decisions komutlarından URL'leri çıkar
                    insert_lines = re.findall(r"INSERT INTO\s+decisions[^;]+;", dump_content, re.IGNORECASE | re.DOTALL)
                    for insert_line in insert_lines:
                        # URL'yi bul (emsal.uyap.gov.tr içeren string)
                        url_matches = re.findall(r"'([^']*emsal[^']*)'", insert_line, re.IGNORECASE)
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
        
        # 2. Manuel okuma denemesi
        try:
            uri = f'file:{corrupted_path}?mode=ro'
            temp_conn = sqlite3.connect(uri, uri=True, timeout=10)
            temp_cursor = temp_conn.cursor()
            
            try:
                temp_cursor.execute("SELECT url FROM decisions")
                rows = temp_cursor.fetchall()
                for row in rows:
                    if row and row[0]:
                        urls.append(row[0])
            except:
                # URL sütunu okunamıyor, tüm sütunları dene
                try:
                    temp_cursor.execute("SELECT * FROM decisions LIMIT 10000")
                    rows = temp_cursor.fetchall()
                    for row in rows:
                        if len(row) >= 2 and row[1]:
                            url = row[1]
                            if isinstance(url, str) and ('emsal' in url.lower() or 'uyap' in url.lower()):
                                urls.append(url)
                except:
                    pass
            
            temp_conn.close()
        except Exception as read_error:
            pass
        
        # URL'leri temizle ve unique yap
        unique_urls = []
        seen = set()
        base_url = "https://emsal.uyap.gov.tr"
        for url in urls:
            if url and url not in seen:
                # Base URL'i çıkar
                if url.startswith(base_url):
                    url = url[len(base_url):]
                elif not url.startswith("/"):
                    # Geçersiz URL, atla
                    continue
                
                unique_urls.append(url)
                seen.add(url)
        
        return unique_urls
        
    except Exception as e:
        print(f"  ⚠ URL çıkarma hatası: {e}")
        return []

def main():
    print("=" * 60)
    print("Bozuk SQLite Veritabanı Dosyalarını Tespit Et ve Düzelt")
    print("=" * 60)
    print(f"\n⚠️  UYARI: Bu script çalışırken istinaf.py script'i DURDURULMALIDIR!")
    print(f"    Aksi halde dosyalar kilitli olabilir ve düzeltilemez.\n")
    print(f"📁 Veritabanı dizini: {DB_BASE_PATH}")
    
    if not os.path.exists(DB_BASE_PATH):
        print(f"❌ Dizin bulunamadı: {DB_BASE_PATH}")
        return
    
    # Tüm decisions.db dosyalarını bul
    db_files = list(Path(DB_BASE_PATH).glob("**/decisions.db"))
    print(f"\n📊 Toplam {len(db_files)} veritabanı dosyası bulundu")
    
    corrupted_files = []
    fts5_broken_files = []
    ok_files = []
    
    print(f"\n🔍 Kontrol ediliyor...")
    print("-" * 60)
    
    for i, db_file in enumerate(db_files, 1):
        rel_path = db_file.relative_to(Path(DB_BASE_PATH))
        print(f"\n[{i}/{len(db_files)}] {rel_path}")
        
        # Integrity check
        is_ok, msg = check_database_integrity(db_file)
        if not is_ok:
            print(f"  ❌ Bozuk: {msg}")
            corrupted_files.append((db_file, msg))
            continue
        
        # FTS5 kontrolü
        fts_ok, fts_msg = check_fts5_table(db_file)
        if not fts_ok:
            print(f"  ⚠ FTS5 bozuk: {fts_msg}")
            fts5_broken_files.append((db_file, fts_msg))
            continue
        
        print(f"  ✅ OK: {msg}, {fts_msg}")
        ok_files.append(db_file)
    
    # Özet
    print("\n" + "=" * 60)
    print("ÖZET")
    print("=" * 60)
    print(f"✅ Sağlam dosyalar: {len(ok_files)}")
    print(f"⚠️  FTS5 bozuk dosyalar: {len(fts5_broken_files)}")
    print(f"❌ Bozuk dosyalar: {len(corrupted_files)}")
    
    # Düzeltme
    if corrupted_files or fts5_broken_files:
        print(f"\n🔧 Düzeltme işlemi başlatılıyor...")
        print("-" * 60)
        
        repaired_count = 0
        failed_count = 0
        recreated_count = 0
        
        # Önce FTS5 bozuk dosyaları düzelt
        for db_file, msg in fts5_broken_files:
            print(f"\n📁 {db_file.relative_to(Path(DB_BASE_PATH))}")
            success, repair_msg = repair_fts5(db_file)
            if success:
                print(f"  ✅ {repair_msg}")
                repaired_count += 1
            else:
                print(f"  ❌ {repair_msg}")
                failed_count += 1
        
        # Sonra bozuk dosyaları düzelt
        for db_file, msg in corrupted_files:
            print(f"\n📁 {db_file.relative_to(Path(DB_BASE_PATH))}")
            
            # Önce URL'leri çıkar (dosya kilitli olsa bile dump ile deneyebiliriz)
            print(f"  📝 URL'ler çıkarılıyor...")
            urls = extract_urls_from_corrupted_database(db_file)
            
            if urls:
                print(f"  ✅ {len(urls)} URL çıkarıldı")
                
                # URL'leri dosyaya kaydet
                urls_file = db_file.parent / f"{db_file.stem}_urls_to_redownload.txt"
                with open(urls_file, 'w', encoding='utf-8') as f:
                    for url in urls:
                        f.write(f"{url}\n")
                print(f"  💾 URL'ler kaydedildi: {urls_file}")
            else:
                print(f"  ⚠ URL çıkarılamadı (dosya çok bozuk olabilir)")
            
            # Şimdi onarmayı dene
            success, repair_msg = repair_database(db_file)
            if success:
                print(f"  ✅ {repair_msg}")
                repaired_count += 1
            else:
                # Düzeltilemedi, veritabanını yeniden oluşturmayı dene
                print(f"  🔄 Veritabanı yeniden oluşturuluyor...")
                success, recreate_msg = recreate_database(db_file)
                if success:
                    print(f"  ✅ {recreate_msg}")
                    recreated_count += 1
                else:
                    print(f"  ❌ {recreate_msg}")
                    failed_count += 1
        
        print("\n" + "=" * 60)
        print("DÜZELTME SONUÇLARI")
        print("=" * 60)
        print(f"✅ Düzeltilen: {repaired_count}")
        print(f"🔄 Yeniden oluşturulan: {recreated_count}")
        print(f"❌ Düzeltilemeyen: {failed_count}")
        
        if failed_count > 0:
            print(f"\n⚠️  {failed_count} dosya düzeltilemedi. Bu dosyalar manuel kontrol gerektirebilir.")
    else:
        print(f"\n✅ Tüm dosyalar sağlam!")
    
    print(f"\n📝 Rapor oluşturuldu: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")

if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("\n\n⚠ Script kullanıcı tarafından durduruldu!")
    except Exception as e:
        print(f"\n❌ Hata: {e}")
        import traceback
        traceback.print_exc()

