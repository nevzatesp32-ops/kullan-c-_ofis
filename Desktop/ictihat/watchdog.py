"""
adalet.py Watchdog Script
adalet.py scriptinin çalışıp çalışmadığını kontrol eder ve durmuşsa otomatik olarak yeniden başlatır.
"""
import subprocess
import time
import os
import sys
from datetime import datetime
from pathlib import Path

# psutil kütüphanesini dene, yoksa alternatif yöntem kullan
try:
    import psutil
    PSUTIL_AVAILABLE = True
except ImportError:
    PSUTIL_AVAILABLE = False

# Script ayarları
SCRIPT_NAME = "adalet.py"
SCRIPT_PATH = Path(__file__).parent / SCRIPT_NAME
CHECK_INTERVAL = 60  # Her 60 saniyede bir kontrol et (dakikada 1)
LOG_FILE = "watchdog_log.txt"
MAX_RESTART_ATTEMPTS = 50  # Ardışık maksimum yeniden başlatma sayısı
RESTART_DELAY = 10  # Yeniden başlatmadan önce bekleme süresi (saniye)
STATUS_LOG_INTERVAL = 5  # Her 5 kontrolde bir durum logu (yaklaşık 5 dakikada bir)

# Windows'ta Python executable'ı bul
def find_python():
    """Python executable'ını bul"""
    python_candidates = [
        sys.executable,  # Mevcut Python
        "python",
        "python3",
        "py",
    ]
    
    for python_cmd in python_candidates:
        try:
            result = subprocess.run(
                [python_cmd, "--version"],
                capture_output=True,
                timeout=5
            )
            if result.returncode == 0:
                return python_cmd
        except:
            continue
    
    return None

def log_message(message):
    """Log mesajını hem konsola hem dosyaya yaz"""
    timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    log_line = f"[{timestamp}] {message}"
    print(log_line)
    
    try:
        with open(LOG_FILE, "a", encoding="utf-8") as f:
            f.write(log_line + "\n")
    except:
        pass

def is_script_running():
    """adalet.py scriptinin çalışıp çalışmadığını kontrol et"""
    try:
        # Script'in tam yolunu normalize et
        script_full_path = str(SCRIPT_PATH.resolve())
        script_full_path_normalized = script_full_path.lower().replace('\\', '/')
        script_name_lower = SCRIPT_NAME.lower()
        
        if PSUTIL_AVAILABLE:
            # psutil ile kontrol (en güvenilir yöntem)
            for proc in psutil.process_iter(['pid', 'name', 'cmdline']):
                try:
                    if proc.info['name'] and 'python' in proc.info['name'].lower():
                        cmdline = proc.info['cmdline']
                        if cmdline:
                            cmdline_str = ' '.join(cmdline).lower()
                            # Script adını veya tam yolunu kontrol et
                            if (script_name_lower in cmdline_str or 
                                script_full_path_normalized in cmdline_str or
                                script_full_path.lower() in cmdline_str):
                                # Watchdog'un kendi process'ini hariç tut
                                if 'watchdog.py' not in cmdline_str:
                                    return True
                except (psutil.NoSuchProcess, psutil.AccessDenied, psutil.ZombieProcess):
                    continue
            return False
        else:
            # psutil yoksa PowerShell kullan
            ps_command = (
                "Get-CimInstance Win32_Process -Filter \"name='python.exe'\" | "
                "Select-Object -ExpandProperty CommandLine"
            )
            
            ps_result = subprocess.run(
                ["powershell", "-Command", ps_command],
                capture_output=True,
                text=True,
                timeout=5,
                creationflags=subprocess.CREATE_NO_WINDOW if sys.platform == "win32" else 0
            )
            
            if ps_result.returncode == 0 and ps_result.stdout:
                for line in ps_result.stdout.split('\n'):
                    line = line.strip()
                    if not line:
                        continue
                    
                    cmdline_lower = line.lower()
                    # Script adını veya tam yolunu kontrol et
                    if (script_name_lower in cmdline_lower or 
                        script_full_path_normalized in cmdline_lower or
                        script_full_path.lower() in cmdline_lower):
                        # Watchdog'un kendi process'ini hariç tut
                        if 'watchdog.py' not in cmdline_lower:
                            return True
            
            return False
    except Exception as e:
        # Hata durumunda güvenli tarafta kal (script çalışmıyor varsay)
        print(f"⚠ Process kontrolü hatası: {e}")
        return False

def start_script():
    """adalet.py scriptini başlat"""
    python_cmd = find_python()
    if not python_cmd:
        log_message("❌ Python bulunamadı!")
        return None
    
    if not SCRIPT_PATH.exists():
        log_message(f"❌ Script bulunamadı: {SCRIPT_PATH}")
        return None
    
    try:
        log_message(f"🔄 Script başlatılıyor: {python_cmd} {SCRIPT_NAME}")
        
        if sys.platform == "win32":
            # PowerShell kullanarak yeni bir pencerede başlat
            # Çalışma dizinini ayarla ve scripti çalıştır
            ps_command = f"Start-Process powershell -ArgumentList '-NoExit', '-Command', 'cd ''{SCRIPT_PATH.parent}''; & ''{python_cmd}'' ''{SCRIPT_PATH}'''"
            subprocess.Popen(
                ["powershell.exe", "-Command", ps_command],
                cwd=SCRIPT_PATH.parent,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                shell=False
            )
            log_message(f"✓ PowerShell penceresi açıldı, script başlatıldı")
            # Dummy process döndür (gerçek process kontrolü is_script_running'de yapılacak)
            class DummyProcess:
                pid = 0
            return DummyProcess()
        else:
            # Linux/Mac için normal başlatma
            process = subprocess.Popen(
                [python_cmd, str(SCRIPT_PATH)],
                cwd=SCRIPT_PATH.parent,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE
            )
            log_message(f"✓ Process başlatıldı (PID: {process.pid})")
            return process
    except Exception as e:
        log_message(f"❌ Script başlatılamadı: {e}")
        return None

def main():
    """Ana watchdog döngüsü"""
    log_message("=" * 60)
    log_message("🔄 Watchdog başlatıldı")
    log_message(f"📁 İzlenen script: {SCRIPT_PATH}")
    log_message(f"⏱ Kontrol aralığı: {CHECK_INTERVAL} saniye")
    log_message("=" * 60)
    
    restart_count = 0
    last_status = None
    check_count = 0
    
    while True:
        try:
            is_running = is_script_running()
            check_count += 1
            
            # Her kontrolde durum logu (sadece script çalışıyorsa)
            if is_running:
                log_message("✓ Script çalışıyor (rutin kontrol)")
            
            # Script durmuşsa logla ve yeniden başlat
            if not is_running:
                if last_status is None or last_status == True:
                    # İlk kontrol veya durum değişikliği (çalışıyordu, şimdi durmuş)
                    log_message("⚠ Script çalışmayı durdurdu!")
                
                if restart_count >= MAX_RESTART_ATTEMPTS:
                    log_message(f"❌ Maksimum yeniden başlatma sayısına ulaşıldı ({MAX_RESTART_ATTEMPTS})")
                    log_message("⏸ Watchdog durduruluyor. Manuel kontrol gerekli.")
                    break
                
                restart_count += 1
                log_message(f"🔄 Yeniden başlatma denemesi {restart_count}/{MAX_RESTART_ATTEMPTS}")
                
                time.sleep(RESTART_DELAY)
                process = start_script()
                
                if process:
                    # Process'in başlaması için kısa bir bekleme
                    log_message("⏳ Process'in başlaması bekleniyor...")
                    time.sleep(5)
                    # Tekrar kontrol et
                    if is_script_running():
                        log_message(f"✓ Yeniden başlatma başarılı (Deneme: {restart_count}/{MAX_RESTART_ATTEMPTS})")
                        restart_count = 0  # Başarılı olduğu için sayacı sıfırla
                    else:
                        log_message(f"⚠ Yeniden başlatma sonrası script hala çalışmıyor")
                else:
                    log_message(f"❌ Process başlatılamadı, yeniden başlatma başarısız")
            
            last_status = is_running
            
            # Bekleme
            time.sleep(CHECK_INTERVAL)
            
        except KeyboardInterrupt:
            log_message("\n⏹ Watchdog kullanıcı tarafından durduruldu")
            break
        except Exception as e:
            # Beklenmeyen hataları sessizce geç, sadece konsola yazdır
            print(f"⚠ Beklenmeyen hata: {e}")
            time.sleep(CHECK_INTERVAL)

if __name__ == "__main__":
    main()

