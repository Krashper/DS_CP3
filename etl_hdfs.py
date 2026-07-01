import os
import sys
import pandas as pd
import requests

# ==============================================================================
# НАСТРОЙКИ СВЯЗИ С ВИРТУАЛКОЙ
# ==============================================================================
HDFS_HOST = 'localhost'
NAMENODE_PORT = 9870
DATANODE_PORT = 9864
HDFS_USER = 'hadoop'
HDFS_TARGET_DIR = '/user/volokh_maria/parquet_datasets'

FILE_EVENTS = 'World Important Dates.csv'
FILE_ACCIDENTS = 'Road Accident Data.csv'

def clean_and_normalize(csv_path):
    """Очистка данных и подготовка структуры к Parquet"""
    if not os.path.exists(csv_path):
        print(f"\n Файл '{csv_path}' не найден в папке проекта VS Code!")
        print("Пожалуйста, положите CSV-файл в ту же папку, где лежит этот скрипт.")
        sys.exit(1)

    print(f"\n[1/3] Чтение датасета: {csv_path}")
    try:
        df = pd.read_csv(csv_path, low_memory=False, encoding='utf-8')
    except Exception:
        df = pd.read_csv(csv_path, low_memory=False, encoding='latin1')

    print("[2/3] Нормализация колонок и удаление дубликатов...")
    # Приводим к нижнему регистру и заменяем пробелы/знаки на snake_case
    df.columns = (
        df.columns.str.strip().str.lower()
                  .str.replace(' ', '_').str.replace('(', '').str.replace(')', '')
                  .str.replace('/', '_').str.replace('.', '_').str.replace('-', '_')
    )
    df = df.drop_duplicates()
    
    # Заменяем текстовые пустые заглушки на реальный Null
    for col in df.select_dtypes(include=['object']).columns:
        df[col] = df[col].astype(str).str.strip()
        df[col] = df[col].replace(['Unknown', 'nan', 'NaN', 'None', 'none'], None)
        
    return df

def upload_to_webhdfs(local_file, filename):
    """
    Прямой обходной путь для NAT VirtualBox:
    Отправляет файл в WebHDFS, принудительно переписывая адрес DataNode на localhost
    """
    hdfs_path = f"{HDFS_TARGET_DIR}/{filename}"
    print(f"[3/3] Отправка {filename} в HDFS...")

    # Шаг 1: Запрашиваем у NameNode разрешение на создание файла
    url_namenode = f"http://{HDFS_HOST}:{NAMENODE_PORT}/webhdfs/v1{hdfs_path}?op=CREATE&user.name={HDFS_USER}&overwrite=true"
    
    try:
        # allow_redirects=False критически важен, чтобы перехватить редирект на DataNode
        response_nn = requests.put(url_namenode, allow_redirects=False, timeout=10)
        
        if response_nn.status_code == 307:
            # Получаем адрес DataNode, который вернула виртуалка (там будет что-то вроде debian:9864)
            raw_redirect_url = response_nn.headers['Location']
            
            # ХАК ДЛЯ СЕТИ: Заменяем внутреннее имя ВМ на наш localhost и рабочий порт DataNode
            host_to_replace = raw_redirect_url.split('/')[2]
            fixed_redirect_url = raw_redirect_url.replace(host_to_replace, f"{HDFS_HOST}:{DATANODE_PORT}")
            
            # Шаг 2: Отправляем сам файл напрямую на DataNode через проброшенный порт
            print(f"-> Перенаправление потока данных на DataNode (через localhost:{DATANODE_PORT})...")
            with open(local_file, 'rb') as f:
                response_dn = requests.put(fixed_redirect_url, data=f, timeout=60)
                
            if response_dn.status_code == 201:
                print(f" [УСПЕХ] Файл '{filename}' успешно сохранен в HDFS!")
                return True
            else:
                print(f" Ошибка DataNode (Код {response_dn.status_code}): {response_dn.text}")
        else:
            print(f" Ошибка NameNode (Код {response_nn.status_code}): {response_nn.text}")
            print("Убедитесь, что папка в HDFS создана командой: hdfs dfs -mkdir -p /user/volokh_maria/parquet_datasets")
    except Exception as e:
        print(f" Критическая сетевая ошибка: {e}")
    return False

def main():

    job_queue = {
        FILE_EVENTS: 'world_important_dates.parquet',
        FILE_ACCIDENTS: 'road_accident_data.parquet'
    }

    for csv_file, parquet_file in job_queue.items():
        try:
            # Обработка в Pandas
            df_normalized = clean_and_normalize(csv_file)
            
            # Локальное сохранение в Parquet
            print(f"Конвертация в формат Parquet: {parquet_file}...")
            df_normalized.to_parquet(parquet_file, engine='pyarrow', compression='snappy', index=False)
            
            # Загрузка
            upload_to_webhdfs(parquet_file, parquet_file)
            print("-" * 60)
        except Exception as error:
            print(f"❌ Общий сбой при обработке: {error}")
            print("-" * 60)

    print("=== ПАЙПЛАЙН ЗАВЕРШИЛ РАБОТУ ===")

if __name__ == '__main__':
    main()