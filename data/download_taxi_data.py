import os
import requests
import random
from pathlib import Path

# Base URL for the dataset
BASE_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_{year}-{month:02d}.parquet"

# Configuration
START_YEAR = 2020
END_YEAR = 2026
DATASET_FOLDER = "dataset"
TEST_MODE = False  # Set to False to download all data
NUM_TEST_SAMPLES = 4  # Number of random samples for testing

def create_folder_structure():
    """Create the dataset folder structure."""
    if not os.path.exists(DATASET_FOLDER):
        os.makedirs(DATASET_FOLDER)
    print(f"Created/verified dataset folder: {DATASET_FOLDER}")

def download_file(url, destination):
    """Download a file from URL to destination."""
    try:
        print(f"Downloading: {url}")
        response = requests.get(url, stream=True, timeout=30)
        
        if response.status_code == 200:
            # Get file size if available
            total_size = int(response.headers.get('content-length', 0))
            
            # Create parent directory if it doesn't exist
            os.makedirs(os.path.dirname(destination), exist_ok=True)
            
            # Download with progress
            with open(destination, 'wb') as f:
                downloaded = 0
                for chunk in response.iter_content(chunk_size=8192):
                    if chunk:
                        f.write(chunk)
                        downloaded += len(chunk)
                        if total_size > 0:
                            progress = (downloaded / total_size) * 100
                            print(f"\rProgress: {progress:.1f}%", end='', flush=True)
            
            print(f"\n✓ Successfully downloaded to: {destination}")
            return True
        elif response.status_code == 404:
            print(f"✗ File not found (404): {url}")
            return False
        else:
            print(f"✗ Failed with status code {response.status_code}: {url}")
            return False
    except requests.exceptions.Timeout:
        print(f"✗ Timeout while downloading: {url}")
        return False
    except Exception as e:
        print(f"✗ Error downloading {url}: {str(e)}")
        return False

def generate_all_dates():
    """Generate all year-month combinations."""
    dates = []
    for year in range(START_YEAR, END_YEAR + 1):
        # 2026 only has January data
        max_month = 1 if year == 2026 else 12
        for month in range(1, max_month + 1):
            dates.append((year, month))
    return dates

def select_test_samples():
    """Select random samples for testing - 1 month from each of 4 different years."""
    years = list(range(START_YEAR, END_YEAR + 1))
    selected_years = random.sample(years, min(NUM_TEST_SAMPLES, len(years)))
    
    test_samples = []
    for year in selected_years:
        # 2026 TLC data is only published through January (match generate_all_dates)
        max_month = 1 if year == 2026 else 12
        month = random.randint(1, max_month)
        test_samples.append((year, month))
    
    return sorted(test_samples)

def download_datasets(test_mode=True):
    """Download the datasets based on the mode."""
    create_folder_structure()
    
    if test_mode:
        print("\n=== TEST MODE: Downloading 4 random samples (1 per year) ===\n")
        dates_to_download = select_test_samples()
        print(f"Selected samples: {dates_to_download}\n")
    else:
        print("\n=== FULL MODE: Downloading all available data ===\n")
        dates_to_download = generate_all_dates()
    
    success_count = 0
    failed_count = 0
    skipped_count = 0
    
    for year, month in dates_to_download:
        # Create year folder
        year_folder = os.path.join(DATASET_FOLDER, str(year))
        
        # Construct URL and destination path
        url = BASE_URL.format(year=year, month=month)
        filename = f"yellow_tripdata_{year}-{month:02d}.parquet"
        destination = os.path.join(year_folder, filename)
        
        # Check if file already exists
        if os.path.exists(destination):
            print(f"⊙ File already exists: {destination}")
            skipped_count += 1
            continue
        
        # Download the file
        if download_file(url, destination):
            success_count += 1
        else:
            failed_count += 1
        
        print()  # Empty line for readability
    
    # Summary
    print("\n" + "=" * 60)
    print("DOWNLOAD SUMMARY")
    print("=" * 60)
    print(f"✓ Successfully downloaded: {success_count}")
    print(f"⊙ Already existed (skipped): {skipped_count}")
    print(f"✗ Failed/Not available: {failed_count}")
    print(f"Total attempted: {len(dates_to_download)}")
    print("=" * 60)

def main():
    """Main function."""
    print("=" * 60)
    print("Yellow Taxi Data Downloader")
    print("=" * 60)
    print(f"Year range: {START_YEAR}-{END_YEAR}")
    print(f"Base URL: {BASE_URL.split('{')[0]}...")
    print(f"Destination: {DATASET_FOLDER}/")
    print("=" * 60)
    
    download_datasets(test_mode=TEST_MODE)
    
    print("\nDone!")

if __name__ == "__main__":
    main()
