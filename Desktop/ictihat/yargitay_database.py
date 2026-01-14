"""
Yargıtay Scraper - SQLite Veritabanı İşlemleri Modülü
Database bağlantı yönetimi, CRUD işlemleri, cache yönetimi
"""
import sqlite3
import json
import threading
import time
from pathlib import Path
from typing import Dict, Optional, List
import re


class DatabaseManager:
    def __init__(self, pcloud_client, temp_dir: str, pcloud_base_path: str, print_lock: threading.Lock):
        self.pcloud_client = pcloud_client
        self.temp_dir = temp_dir
        self.pcloud_base_path = pcloud_base_path
        self.print_lock = print_lock
        
        # DB bağlantıları ve lock'lar
        self.db_connections = {}
        self.db_locks = {}
        
        # Cache
        self.url_cache = {}  # {pcloud_path: {url: True/False}}
        self.url_cache_lock = threading.Lock()
        
        # Dirty databases (pCloud'a yüklenecek)
        self.dirty_databases = set()
        
        # Bozuk dosyalar
        self.corrupted_db_files = []
        
    def get_pcloud_path(self, decision_data: Dict) -> str:
        """Metadata'dan pCloud path'i oluştur"""
        metadata = decision_data.get('metadata', {})
        daire = metadata.get('daire', '') or decision_data.get('daire', '')
        
        category = 'Diger'
        subfolder = 'unknown'
        
        if daire:
            daire_clean = daire.strip()
            daire_lower = daire_clean.lower()
            
            if 'hukuk genel kurulu' in daire_lower:
                category = 'Hukuk Genel Kurulu'
                subfolder = daire_clean
            elif 'ceza genel kurulu' in daire_lower:
                category = 'Ceza Genel Kurulu'
                subfolder = daire_clean
            elif 'hukuk dairesi' in daire_lower:
                category = 'Hukuk Daireleri'
                subfolder = daire_clean
            elif 'ceza dairesi' in daire_lower:
                category = 'Ceza Daireleri'
                subfolder = daire_clean
            elif 'başkanlar kurulu' in daire_lower:
                if 'hukuk' in daire_lower:
                    category = 'Hukuk Daireleri Başkanlar Kurulu'
                elif 'ceza' in daire_lower:
                    category = 'Ceza Daireleri Başkanlar Kurulu'
                else:
                    category = 'Başkanlar Kurulu'
                subfolder = daire_clean
            elif 'kurulu' in daire_lower or 'kurul' in daire_lower:
                category = 'Kurullar'
                subfolder = daire_clean
            else:
                category = 'Daireler'
                subfolder = daire_clean
        
        path_parts = [self.pcloud_base_path]
        for part in (category, subfolder):
            safe_part = part if part else 'unknown'
            part_clean = re.sub(r'[<>:"/\\|?*]', '_', safe_part)
            path_parts.append(part_clean or 'unknown')
        
        path_parts.append('decisions.db')
        return '/'.join(path_parts)
    
    def get_temp_db_path(self, pcloud_path: str) -> Path:
        """pCloud path'inden geçici dosya path'i oluştur"""
        path_parts = pcloud_path.split('/')
        temp_folder = Path(self.temp_dir) / "yargitay_pcloud"
        for part in path_parts[:-1]:
            temp_folder = temp_folder / part
        temp_folder.mkdir(parents=True, exist_ok=True)
        return temp_folder / path_parts[-1]
    
    def get_db_connection(self, pcloud_path: str):
        """Veritabanı bağlantısı al"""
        # Bağlantı cache kontrolü
        if pcloud_path in self.db_connections:
            try:
                self.db_connections[pcloud_path].execute("SELECT 1")
                return self.db_connections[pcloud_path], self.db_locks[pcloud_path]
            except:
                try:
                    self.db_connections[pcloud_path].close()
                except:
                    pass
                del self.db_connections[pcloud_path]
                if pcloud_path in self.db_locks:
                    del self.db_locks[pcloud_path]
        
        # Dosyayı indir veya yeni oluştur
        temp_path = self.pcloud_client.download_file(pcloud_path, self.get_temp_db_path)
        if temp_path is None:
            temp_path = self.get_temp_db_path(pcloud_path)
        
        # Bağlantı oluştur
        try:
            conn = sqlite3.connect(str(temp_path), check_same_thread=False)
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("PRAGMA synchronous=NORMAL")
            self._create_tables(conn)
        except sqlite3.DatabaseError as db_error:
            error_msg = str(db_error).lower()
            if "malformed" in error_msg:
                if pcloud_path not in self.corrupted_db_files:
                    self.corrupted_db_files.append(pcloud_path)
                
                if temp_path.exists():
                    try:
                        temp_path.unlink()
                    except:
                        pass
                
                temp_path = self.get_temp_db_path(pcloud_path)
                temp_path.parent.mkdir(parents=True, exist_ok=True)
                
                conn = sqlite3.connect(str(temp_path), check_same_thread=False)
                conn.execute("PRAGMA journal_mode=WAL")
                conn.execute("PRAGMA synchronous=NORMAL")
                self._create_tables(conn)
            else:
                raise
        
        # Cache'e ekle
        self.db_connections[pcloud_path] = conn
        self.db_locks[pcloud_path] = threading.Lock()
        
        return conn, self.db_locks[pcloud_path]
    
    def _create_tables(self, conn):
        """Tablo oluştur"""
        cursor = conn.cursor()
        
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
        
        cursor.execute("CREATE INDEX IF NOT EXISTS idx_url ON decisions(url)")
        cursor.execute("CREATE INDEX IF NOT EXISTS idx_created_at ON decisions(created_at)")
        
        conn.commit()
    
    def save_to_sqlite(self, decision_data: Dict, url: str = None, base_url: str = "") -> bool:
        """Kararı SQLite'a kaydet"""
        check_url = url or decision_data.get('url', '')
        if check_url.startswith(f"{base_url}/"):
            check_url = check_url[len(f"{base_url}/"):]
        
        pcloud_path = None
        
        try:
            content = decision_data.get('content', '')
            if not content or len(content.strip()) < 100:
                return False
            
            pcloud_path = self.get_pcloud_path(decision_data)
            conn, lock = self.get_db_connection(pcloud_path)
            
            with lock:
                cursor = conn.cursor()
                
                # URL zaten varsa atla
                cursor.execute("SELECT id FROM decisions WHERE url = ?", (check_url,))
                if cursor.fetchone():
                    with self.url_cache_lock:
                        if pcloud_path not in self.url_cache:
                            self.url_cache[pcloud_path] = {}
                        self.url_cache[pcloud_path][check_url] = True
                    return True
                
                # Kaydet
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
                
                conn.commit()
                
                # WAL checkpoint
                try:
                    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
                except:
                    pass
                
                # Dirty databases'e ekle
                self.dirty_databases.add(pcloud_path)
                
                # Cache'e kaydet
                with self.url_cache_lock:
                    if pcloud_path not in self.url_cache:
                        self.url_cache[pcloud_path] = {}
                    self.url_cache[pcloud_path][check_url] = True
                
                return True
                
        except sqlite3.IntegrityError:
            with self.url_cache_lock:
                if pcloud_path and pcloud_path not in self.url_cache:
                    self.url_cache[pcloud_path] = {}
                if pcloud_path:
                    self.url_cache[pcloud_path][check_url] = True
            return True
        except Exception as e:
            with self.print_lock:
                print(f"  ✗ SQLite kayıt hatası: {e}")
            return False
    
    def check_url_in_cache(self, url: str, pcloud_path: str) -> bool:
        """URL'nin cache'de olup olmadığını kontrol et"""
        with self.url_cache_lock:
            if pcloud_path in self.url_cache and url in self.url_cache[pcloud_path]:
                return self.url_cache[pcloud_path][url]
        return False
    
    def cleanup(self):
        """Tüm bağlantıları kapat"""
        for pcloud_path, conn in self.db_connections.items():
            try:
                conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
                conn.close()
            except:
                pass
        self.db_connections.clear()
        self.db_locks.clear()

