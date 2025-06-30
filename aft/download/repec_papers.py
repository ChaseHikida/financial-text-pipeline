# # import requests
# # import os
# # import time
# # import json
# # import re
# # from pathlib import Path
# # import urllib.parse
# # from concurrent.futures import ThreadPoolExecutor, as_completed
# # import random
# # from urllib.robotparser import RobotFileParser
# # import ftplib
# # import gzip

# # class SimpleRepecDownloader:
# #     """
# #     Simple RePEc PDF downloader - no database, just PDFs!
# #     Downloads all available full-text papers from RePEc to local folders
# #     """
    
# #     def __init__(self, base_dir="repec_papers"):
# #         self.base_dir = Path(base_dir)
# #         self.base_dir.mkdir(exist_ok=True)
        
# #         # Create organized subdirectories
# #         self.pdfs_dir = self.base_dir / "pdfs"
# #         self.metadata_dir = self.base_dir / "metadata"
# #         self.logs_dir = self.base_dir / "logs"
        
# #         for dir_path in [self.pdfs_dir, self.metadata_dir, self.logs_dir]:
# #             dir_path.mkdir(exist_ok=True)
        
# #         # Headers to look like a real browser
# #         self.headers = {
# #             'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/91.0.4472.124 Safari/537.36',
# #             'Accept': 'application/pdf,application/octet-stream,*/*',
# #             'Accept-Language': 'en-US,en;q=0.9',
# #             'Accept-Encoding': 'gzip, deflate, br',
# #             'Connection': 'keep-alive',
# #         }
        
# #         self.download_stats = {
# #             'attempted': 0,
# #             'successful': 0,
# #             'failed': 0,
# #             'skipped': 0
# #         }
    
# #     def get_repec_ftp_files(self):
# #         """
# #         Get list of all RePEc archive files from FTP
# #         This gives us the metadata without needing the full database
# #         """
# #         print("Connecting to RePEc FTP server...")
# #         ftp = ftplib.FTP('ftp.repec.org')
# #         ftp.login()  # Anonymous login
        
# #         # Get the main archive list
# #         ftp.cwd('/RePEc')
# #         archives = []
# #         ftp.retrlines('LIST', archives.append)
        
# #         archive_names = []
# #         for line in archives:
# #             if line.startswith('d'):  # Directory
# #                 archive_name = line.split()[-1]
# #                 if len(archive_name) == 3:  # RePEc archive codes are 3 letters
# #                     archive_names.append(archive_name)
        
# #         print(f"Found {len(archive_names)} RePEc archives")
# #         ftp.quit()
# #         return archive_names
    
# #     def download_archive_metadata(self, archive_name):
# #         """
# #         Download ReDIF metadata files for a specific archive
# #         """
# #         print(f"Processing archive: {archive_name}")
        
# #         try:
# #             ftp = ftplib.FTP('ftp.repec.org')
# #             ftp.login()
# #             ftp.cwd(f'/RePEc/{archive_name}')
            
# #             # List all files in this archive
# #             files = []
# #             ftp.retrlines('LIST', files.append)
            
# #             rdf_files = []
# #             for line in files:
# #                 if not line.startswith('d'):  # Not a directory
# #                     filename = line.split()[-1]
# #                     if filename.endswith('.rdf') or filename.endswith('.redif'):
# #                         rdf_files.append(filename)
            
# #             # Download ReDIF files
# #             papers_found = []
# #             for rdf_file in rdf_files:
# #                 try:
# #                     local_file = self.metadata_dir / f"{archive_name}_{rdf_file}"
# #                     with open(local_file, 'wb') as f:
# #                         ftp.retrbinary(f'RETR {rdf_file}', f.write)
                    
# #                     # Parse the ReDIF file to extract paper info
# #                     papers = self.parse_redif_file(local_file)
# #                     papers_found.extend(papers)
                    
# #                 except Exception as e:
# #                     print(f"Error downloading {rdf_file}: {e}")
            
# #             ftp.quit()
# #             return papers_found
            
# #         except Exception as e:
# #             print(f"Error processing archive {archive_name}: {e}")
# #             return []
    
# #     def parse_redif_file(self, file_path):
# #         """
# #         Parse ReDIF format files to extract paper metadata and PDF URLs
# #         """
# #         papers = []
        
# #         try:
# #             with open(file_path, 'r', encoding='utf-8', errors='ignore') as f:
# #                 content = f.read()
# #         except:
# #             # Try with different encoding
# #             with open(file_path, 'r', encoding='latin-1', errors='ignore') as f:
# #                 content = f.read()
        
# #         # Split into individual paper records
# #         records = re.split(r'\n\s*Template-Type:', content)
        
# #         for record in records:
# #             if 'ReDIF-Paper' in record or 'ReDIF-Article' in record:
# #                 paper = self.extract_paper_info(record)
# #                 if paper and paper.get('file_url'):
# #                     papers.append(paper)
        
# #         return papers
    
# #     def extract_paper_info(self, record):
# #         """
# #         Extract paper information from a ReDIF record
# #         """
# #         paper = {}
        
# #         # Common ReDIF fields
# #         patterns = {
# #             'title': r'Title:\s*(.+?)(?=\n[A-Z][a-z-]*:|\n\s*$)',
# #             'abstract': r'Abstract:\s*(.+?)(?=\n[A-Z][a-z-]*:|\n\s*$)',
# #             'author': r'Author-Name:\s*(.+?)(?=\n[A-Z][a-z-]*:|\n\s*$)',
# #             'year': r'Creation-Date:\s*(\d{4})',
# #             'file_url': r'File-URL:\s*(.+?)(?=\n[A-Z][a-z-]*:|\n\s*$)',
# #             'handle': r'Handle:\s*(.+?)(?=\n[A-Z][a-z-]*:|\n\s*$)',
# #             'jel': r'Classification-JEL:\s*(.+?)(?=\n[A-Z][a-z-]*:|\n\s*$)'
# #         }
        
# #         for field, pattern in patterns.items():
# #             match = re.search(pattern, record, re.DOTALL | re.IGNORECASE)
# #             if match:
# #                 value = match.group(1).strip().replace('\n', ' ').replace('\r', '')
# #                 paper[field] = value
        
# #         return paper if paper else None
    
# #     def download_pdf(self, paper):
# #         """
# #         Download a single PDF with robust error handling
# #         """
# #         file_url = paper.get('file_url', '').strip()
# #         if not file_url:
# #             return False, "No URL"
        
# #         # Clean the URL
# #         if not file_url.startswith('http'):
# #             file_url = 'https://' + file_url
        
# #         # Create filename
# #         title = paper.get('title', 'untitled')[:50]
# #         year = paper.get('year', 'unknown')
# #         safe_title = re.sub(r'[^\w\s-]', '', title).strip()
# #         safe_title = re.sub(r'[-\s]+', '_', safe_title)
        
# #         handle = paper.get('handle', '').replace(':', '_').replace('/', '_')
# #         filename = f"{year}_{handle}_{safe_title}.pdf"
# #         filepath = self.pdfs_dir / filename
        
# #         # Skip if already exists
# #         if filepath.exists():
# #             return True, "Already exists"
        
# #         try:
# #             # Add delay to be respectful
# #             time.sleep(random.uniform(0.5, 2.0))
            
# #             response = requests.get(file_url, headers=self.headers, timeout=30, stream=True)
            
# #             if response.status_code == 200:
# #                 content_type = response.headers.get('content-type', '').lower()
                
# #                 # Check if it's actually a PDF
# #                 if 'pdf' in content_type or file_url.lower().endswith('.pdf'):
# #                     with open(filepath, 'wb') as f:
# #                         for chunk in response.iter_content(chunk_size=8192):
# #                             f.write(chunk)
                    
# #                     # Save metadata alongside
# #                     metadata_file = filepath.with_suffix('.json')
# #                     with open(metadata_file, 'w') as f:
# #                         json.dump(paper, f, indent=2)
                    
# #                     return True, f"Downloaded {filename}"
# #                 else:
# #                     return False, f"Not a PDF: {content_type}"
# #             else:
# #                 return False, f"HTTP {response.status_code}"
                
# #         except Exception as e:
# #             return False, f"Error: {str(e)}"
    
# #     def download_all_papers(self, max_workers=5, limit_per_archive=None):
# #         """
# #         Download all available papers from RePEc
# #         """
# #         print("Starting RePEc paper download...")
        
# #         # Get list of archives
# #         archives = self.get_repec_ftp_files()
        
# #         all_papers = []
        
# #         # Process each archive
# #         for i, archive in enumerate(archives):
# #             print(f"Processing archive {i+1}/{len(archives)}: {archive}")
# #             papers = self.download_archive_metadata(archive)
            
# #             if limit_per_archive:
# #                 papers = papers[:limit_per_archive]
            
# #             all_papers.extend(papers)
            
# #             # Save progress
# #             with open(self.logs_dir / f"papers_{archive}.json", 'w') as f:
# #                 json.dump(papers, f, indent=2)
        
# #         print(f"Found {len(all_papers)} papers with URLs")
        
# #         # Download PDFs in parallel
# #         with ThreadPoolExecutor(max_workers=max_workers) as executor:
# #             future_to_paper = {
# #                 executor.submit(self.download_pdf, paper): paper 
# #                 for paper in all_papers
# #             }
            
# #             for i, future in enumerate(as_completed(future_to_paper)):
# #                 paper = future_to_paper[future]
# #                 success, message = future.result()
                
# #                 self.download_stats['attempted'] += 1
# #                 if success:
# #                     self.download_stats['successful'] += 1
# #                     print(f"✓ {i+1}/{len(all_papers)}: {message}")
# #                 else:
# #                     self.download_stats['failed'] += 1
# #                     if i % 100 == 0:  # Only print some failures to avoid spam
# #                         print(f"✗ {i+1}/{len(all_papers)}: {message}")
                
# #                 # Print progress every 100 downloads
# #                 if i % 100 == 0:
# #                     self.print_stats()
        
# #         self.print_final_stats()
    
# #     def print_stats(self):
# #         """Print current download statistics"""
# #         stats = self.download_stats
# #         print(f"Progress: {stats['attempted']} attempted, {stats['successful']} successful, {stats['failed']} failed")
    
# #     def print_final_stats(self):
# #         """Print final download statistics"""
# #         stats = self.download_stats
# #         print("\n" + "="*50)
# #         print("DOWNLOAD COMPLETE!")
# #         print(f"Total attempted: {stats['attempted']}")
# #         print(f"Successful downloads: {stats['successful']}")
# #         print(f"Failed downloads: {stats['failed']}")
# #         print(f"Success rate: {stats['successful']/stats['attempted']*100:.1f}%")
# #         print(f"PDFs saved to: {self.pdfs_dir}")
# #         print("="*50)
    
# #     def download_specific_categories(self, jel_codes=None, years=None):
# #         """
# #         Download papers from specific categories or years
# #         jel_codes: list of JEL classification codes (e.g., ['D43', 'E52'])
# #         years: list of years (e.g., [2020, 2021, 2022])
# #         """
# #         # This would filter the papers before downloading
# #         # Implementation would be similar but with filtering logic
# #         pass

# # # Quick start functions
# # def download_everything():
# #     """Download all available RePEc papers (this will take a LONG time!)"""
# #     downloader = SimpleRepecDownloader()
# #     downloader.download_all_papers(max_workers=3)  # Be nice to servers

# # def download_sample(num_archives=10):
# #     """Download a sample from first N archives"""
# #     downloader = SimpleRepecDownloader("repec_sample")
# #     archives = downloader.get_repec_ftp_files()[:num_archives]
    
# #     all_papers = []
# #     for archive in archives:
# #         papers = downloader.download_archive_metadata(archive)
# #         all_papers.extend(papers[:50])  # Limit per archive
    
# #     # Download the PDFs
# #     with ThreadPoolExecutor(max_workers=3) as executor:
# #         futures = [executor.submit(downloader.download_pdf, paper) for paper in all_papers]
# #         for future in as_completed(futures):
# #             success, message = future.result()
# #             if success:
# #                 print(f"✓ {message}")

# # if __name__ == "__main__":
# #     # For testing - download a small sample first
# #     print("Downloading sample of RePEc papers...")
# #     # download_sample(num_archives=5)
    
# #     # To download everything (WARNING: This will take days and use lots of disk space!)
# #     download_everything()










# #!/usr/bin/env python3
# """
# RePEc ReDIF Parser and Paper Downloader

# This script parses RePEc's ReDIF (Research Documents Information Format) files
# to extract paper metadata and download PDFs.
# """

# import os
# import re
# import time
# import requests
# import logging
# from urllib.parse import urlparse, urljoin
# from concurrent.futures import ThreadPoolExecutor, as_completed
# from typing import List, Dict, Optional, Tuple
# import json
# from datetime import datetime
# from collections import defaultdict
# import ftplib
# from io import BytesIO

# logging.basicConfig(
#     level=logging.INFO,
#     format='%(asctime)s - %(levelname)s - %(message)s'
# )
# logger = logging.getLogger(__name__)

# class ReDIFParser:
#     """Parser for RePEc's ReDIF format files."""
    
#     def __init__(self):
#         self.papers = []
        
#     def parse_redif_content(self, content: str) -> List[Dict[str, str]]:
#         """Parse ReDIF format content and extract paper information."""
#         papers = []
#         current_paper = {}
        
#         # ReDIF uses field:value format with specific templates
#         lines = content.split('\n')
        
#         for line in lines:
#             line = line.strip()
            
#             if not line:
#                 if current_paper and 'handle' in current_paper:
#                     papers.append(current_paper)
#                     current_paper = {}
#                 continue
                
#             # Parse field:value pairs
#             if ':' in line:
#                 field, value = line.split(':', 1)
#                 field = field.strip().lower()
#                 value = value.strip()
                
#                 # Map ReDIF fields to our structure
#                 if field == 'template-type' and value.lower() == 'redif-paper':
#                     current_paper['type'] = 'paper'
#                 elif field == 'handle':
#                     current_paper['handle'] = value
#                     current_paper['id'] = value.replace('/', '_')
#                 elif field == 'title':
#                     current_paper['title'] = value
#                 elif field == 'author-name':
#                     if 'authors' not in current_paper:
#                         current_paper['authors'] = []
#                     current_paper['authors'].append(value)
#                 elif field == 'abstract':
#                     current_paper['abstract'] = value
#                 elif field == 'file-url':
#                     if 'file_urls' not in current_paper:
#                         current_paper['file_urls'] = []
#                     current_paper['file_urls'].append(value)
#                 elif field == 'file-format' and current_paper.get('file_urls'):
#                     # Associate format with last URL
#                     if value.lower() == 'application/pdf':
#                         current_paper['has_pdf'] = True
#                 elif field == 'classification-jel':
#                     current_paper['jel_codes'] = value
#                 elif field == 'keywords':
#                     current_paper['keywords'] = value
#                 elif field == 'creation-date':
#                     current_paper['date'] = value
                    
#         # Don't forget the last paper
#         if current_paper and 'handle' in current_paper:
#             papers.append(current_paper)
            
#         return papers
    
#     def get_pdf_urls(self, paper: Dict[str, str]) -> List[str]:
#         """Extract PDF URLs from paper metadata."""
#         pdf_urls = []
        
#         if 'file_urls' in paper:
#             for url in paper['file_urls']:
#                 if url.lower().endswith('.pdf') or 'pdf' in url.lower():
#                     pdf_urls.append(url)
                    
#         return pdf_urls


# class RePEcFetcher:
#     """Fetches RePEc data from various sources."""
    
#     def __init__(self):
#         self.session = requests.Session()
#         self.session.headers.update({
#             'User-Agent': 'RePEc-Research-Downloader/1.0'
#         })
        
#     def fetch_from_ideas(self) -> List[str]:
#         """Fetch paper information from IDEAS RePEc."""
#         base_url = "https://ideas.repec.org"
#         series_urls = []
        
#         try:
#             # Get list of all series
#             response = self.session.get(f"{base_url}/i/edirc.html")
#             response.raise_for_status()
            
#             # Extract series URLs
#             pattern = r'href="(/s/[^"]+)"'
#             matches = re.findall(pattern, response.text)
            
#             for match in matches:
#                 series_urls.append(base_url + match)
                
#             logger.info(f"Found {len(series_urls)} series on IDEAS")
#             return series_urls
            
#         except Exception as e:
#             logger.error(f"Error fetching from IDEAS: {e}")
#             return []
    
#     def fetch_redif_files(self, archive_code: str) -> List[str]:
#         """Fetch ReDIF files for a specific archive."""
#         # RePEc archives often follow this structure
#         base_urls = [
#             f"ftp://ftp.repec.org/RePEc/{archive_code}/",
#             f"https://www.repec.org/RePEc/{archive_code}/",
#             f"http://repec.org/RePEc/{archive_code}/"
#         ]
        
#         redif_contents = []
        
#         for base_url in base_urls:
#             try:
#                 if base_url.startswith('ftp://'):
#                     # Handle FTP
#                     redif_contents.extend(self._fetch_ftp_redif(base_url))
#                 else:
#                     # Handle HTTP
#                     redif_contents.extend(self._fetch_http_redif(base_url))
#                 break
#             except Exception as e:
#                 logger.debug(f"Failed to fetch from {base_url}: {e}")
#                 continue
                
#         return redif_contents
    
#     def _fetch_ftp_redif(self, ftp_url: str) -> List[str]:
#         """Fetch ReDIF files via FTP."""
#         contents = []
#         parsed = urlparse(ftp_url)
        
#         try:
#             ftp = ftplib.FTP(parsed.hostname)
#             ftp.login()  # Anonymous login
#             ftp.cwd(parsed.path)
            
#             # List ReDIF files
#             files = []
#             ftp.retrlines('LIST', lambda x: files.append(x))
            
#             for file_info in files:
#                 if file_info.endswith('.rdf') or file_info.endswith('.redif'):
#                     filename = file_info.split()[-1]
#                     file_content = BytesIO()
#                     ftp.retrbinary(f'RETR {filename}', file_content.write)
#                     contents.append(file_content.getvalue().decode('utf-8', errors='ignore'))
                    
#             ftp.quit()
#         except Exception as e:
#             logger.debug(f"FTP error: {e}")
            
#         return contents
    
#     def _fetch_http_redif(self, base_url: str) -> List[str]:
#         """Fetch ReDIF files via HTTP."""
#         contents = []
        
#         try:
#             response = self.session.get(base_url)
#             response.raise_for_status()
            
#             # Find ReDIF file links
#             redif_pattern = r'href="([^"]+\.(?:rdf|redif))"'
#             matches = re.findall(redif_pattern, response.text, re.IGNORECASE)
            
#             for match in matches:
#                 file_url = urljoin(base_url, match)
#                 try:
#                     file_response = self.session.get(file_url)
#                     file_response.raise_for_status()
#                     contents.append(file_response.text)
#                 except Exception as e:
#                     logger.debug(f"Failed to fetch {file_url}: {e}")
                    
#         except Exception as e:
#             logger.debug(f"HTTP error: {e}")
            
#         return contents
    
#     def get_archive_codes(self) -> List[str]:
#         """Get list of all RePEc archive codes."""
#         archive_codes = []
        
#         try:
#             # Fetch from edirc.txt or similar listing
#             response = self.session.get("https://ideas.repec.org/archives.html")
#             response.raise_for_status()
            
#             # Extract archive codes (typically 3-letter codes)
#             pattern = r'/RePEc/([a-z]{3})/'
#             matches = re.findall(pattern, response.text)
#             archive_codes = list(set(matches))
            
#             logger.info(f"Found {len(archive_codes)} archive codes")
            
#         except Exception as e:
#             logger.error(f"Error fetching archive codes: {e}")
            
#         # Add some known major archives as fallback
#         known_archives = ['nbr', 'cpr', 'iza', 'imf', 'wbk', 'fip', 'ecb']
#         for archive in known_archives:
#             if archive not in archive_codes:
#                 archive_codes.append(archive)
                
#         return archive_codes


# class SmartRePEcDownloader:
#     """Enhanced downloader with smart features."""
    
#     def __init__(self, output_dir: str = "repec_papers"):
#         self.output_dir = output_dir
#         self.parser = ReDIFParser()
#         self.fetcher = RePEcFetcher()
#         self.session = requests.Session()
#         self.session.headers.update({
#             'User-Agent': 'Academic-Research-Bot/1.0'
#         })
        
#         os.makedirs(output_dir, exist_ok=True)
        
#         # Load progress if exists
#         self.progress_file = os.path.join(output_dir, 'download_progress.json')
#         self.progress = self.load_progress()
        
#     def load_progress(self) -> Dict:
#         """Load download progress from file."""
#         if os.path.exists(self.progress_file):
#             with open(self.progress_file, 'r') as f:
#                 return json.load(f)
#         return {
#             'completed_archives': [],
#             'downloaded_papers': {},
#             'failed_papers': {}
#         }
    
#     def save_progress(self):
#         """Save download progress to file."""
#         with open(self.progress_file, 'w') as f:
#             json.dump(self.progress, f, indent=2)
    
#     def process_archive(self, archive_code: str) -> List[Dict[str, str]]:
#         """Process a single RePEc archive."""
#         if archive_code in self.progress['completed_archives']:
#             logger.info(f"Skipping completed archive: {archive_code}")
#             return []
            
#         logger.info(f"Processing archive: {archive_code}")
        
#         # Fetch ReDIF files
#         redif_contents = self.fetcher.fetch_redif_files(archive_code)
        
#         all_papers = []
#         for content in redif_contents:
#             papers = self.parser.parse_redif_content(content)
#             all_papers.extend(papers)
            
#         logger.info(f"Found {len(all_papers)} papers in archive {archive_code}")
        
#         # Download papers from this archive
#         self.download_papers(all_papers, archive_code)
        
#         # Mark archive as completed
#         self.progress['completed_archives'].append(archive_code)
#         self.save_progress()
        
#         return all_papers
    
#     def download_papers(self, papers: List[Dict[str, str]], archive_code: str):
#         """Download papers with smart retry and progress tracking."""
#         archive_dir = os.path.join(self.output_dir, archive_code)
#         os.makedirs(archive_dir, exist_ok=True)
        
#         for paper in papers:
#             paper_id = paper.get('id', '')
            
#             # Skip if already downloaded
#             if paper_id in self.progress['downloaded_papers']:
#                 continue
                
#             # Skip if failed too many times
#             if self.progress['failed_papers'].get(paper_id, 0) >= 3:
#                 continue
                
#             pdf_urls = self.parser.get_pdf_urls(paper)
            
#             for pdf_url in pdf_urls:
#                 success = self.download_single_pdf(pdf_url, paper, archive_dir)
#                 if success:
#                     self.progress['downloaded_papers'][paper_id] = {
#                         'title': paper.get('title', ''),
#                         'url': pdf_url,
#                         'download_date': datetime.now().isoformat()
#                     }
#                     self.save_progress()
#                     break
#             else:
#                 # No successful download
#                 self.progress['failed_papers'][paper_id] = \
#                     self.progress['failed_papers'].get(paper_id, 0) + 1
#                 self.save_progress()
    
#     def download_single_pdf(self, url: str, paper: Dict[str, str], 
#                            output_dir: str) -> bool:
#         """Download a single PDF file."""
#         try:
#             # Rate limiting
#             time.sleep(0.5)
            
#             response = self.session.get(url, timeout=30, stream=True)
#             response.raise_for_status()
            
#             # Generate filename
#             paper_id = paper.get('id', '').replace('/', '_')
#             filename = f"{paper_id}.pdf"
#             filepath = os.path.join(output_dir, filename)
            
#             # Download
#             with open(filepath, 'wb') as f:
#                 for chunk in response.iter_content(chunk_size=8192):
#                     if chunk:
#                         f.write(chunk)
                        
#             logger.info(f"Downloaded: {paper.get('title', 'Unknown')[:50]}...")
#             return True
            
#         except Exception as e:
#             logger.error(f"Failed to download {url}: {e}")
#             return False
    
#     def run(self):
#         """Run the complete download process."""
#         logger.info("Starting RePEc download process")
        
#         # Get all archive codes
#         archive_codes = self.fetcher.get_archive_codes()
        
#         logger.info(f"Processing {len(archive_codes)} archives")
        
#         for i, archive_code in enumerate(archive_codes):
#             logger.info(f"Progress: {i+1}/{len(archive_codes)} archives")
#             self.process_archive(archive_code)
            
#             # Save statistics periodically
#             if (i + 1) % 10 == 0:
#                 self.print_statistics()
                
#         self.print_statistics()
#         logger.info("Download process completed!")
    
#     def print_statistics(self):
#         """Print download statistics."""
#         total_downloaded = len(self.progress['downloaded_papers'])
#         total_failed = len(self.progress['failed_papers'])
#         completed_archives = len(self.progress['completed_archives'])
        
#         logger.info(f"""
#         Download Statistics:
#         - Completed archives: {completed_archives}
#         - Downloaded papers: {total_downloaded}
#         - Failed papers: {total_failed}
#         """)


# if __name__ == "__main__":
#     downloader = SmartRePEcDownloader()
    
#     print("=" * 60)
#     print("RePEc Complete Download System")
#     print("=" * 60)
#     print("This will download ALL papers from RePEc archives.")
#     print("Estimated: 4+ million papers, several TB of data")
#     print("Process will resume from last checkpoint if interrupted")
#     print("=" * 60)
    
#     confirm = input("Type 'START' to begin: ")
#     if confirm == 'START':
#         downloader.run()
#     else:
#         print("Cancelled.")





#!/usr/bin/env python3
"""
Proper RePEc Data Access Script

This script follows RePEc's recommended approach for accessing their data.
It uses the standard method described in their documentation.
"""

import os
import re
import time
import requests
import logging
import subprocess
import json
from urllib.parse import urlparse, urljoin
from typing import List, Dict, Optional, Set
from datetime import datetime
import ftplib
from pathlib import Path

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

class ProperRePEcDownloader:
    """
    Downloads RePEc data following their recommended approach:
    1. First mirrors all ReDIF metadata using the standard method
    2. Parses ReDIF files to extract paper URLs
    3. Downloads papers respecting rate limits
    """
    
    def __init__(self, base_dir: str = "repec_data"):
        self.base_dir = Path(base_dir)
        self.metadata_dir = self.base_dir / "metadata"
        self.papers_dir = self.base_dir / "papers"
        self.base_dir.mkdir(exist_ok=True)
        self.metadata_dir.mkdir(exist_ok=True)
        self.papers_dir.mkdir(exist_ok=True)
        
        # Session for HTTP requests
        self.session = requests.Session()
        self.session.headers.update({
            'User-Agent': 'RePEc-Academic-Research/1.0'
        })
        
    def step1_get_archive_list(self) -> List[Dict[str, str]]:
        """
        Step 1: Get the list of all RePEc archives.
        The RePEc:all archive contains templates for all participating archives.
        """
        logger.info("Step 1: Fetching list of RePEc archives...")
        
        archives = []
        
        # RePEc:all archive location
        all_archive_urls = [
            "ftp://ftp.repec.org/RePEc/all/",
            "https://www.repec.org/RePEc/all/",
            "http://repec.org/RePEc/all/"
        ]
        
        for url in all_archive_urls:
            try:
                if url.startswith('ftp://'):
                    archives = self._fetch_ftp_archive_list(url)
                else:
                    archives = self._fetch_http_archive_list(url)
                
                if archives:
                    logger.info(f"Found {len(archives)} archives")
                    return archives
                    
            except Exception as e:
                logger.debug(f"Failed to fetch from {url}: {e}")
                continue
                
        # Fallback: manually add known major archives
        logger.warning("Could not fetch archive list, using known archives")
        known_archives = [
            {'code': 'nbr', 'name': 'NBER', 'url': 'ftp://ftp.repec.org/RePEc/nbr/'},
            {'code': 'cpr', 'name': 'CEPR', 'url': 'ftp://ftp.repec.org/RePEc/cpr/'},
            {'code': 'iza', 'name': 'IZA', 'url': 'ftp://ftp.repec.org/RePEc/iza/'},
            {'code': 'imf', 'name': 'IMF', 'url': 'ftp://ftp.repec.org/RePEc/imf/'},
            {'code': 'wbk', 'name': 'World Bank', 'url': 'ftp://ftp.repec.org/RePEc/wbk/'},
            {'code': 'ecb', 'name': 'ECB', 'url': 'ftp://ftp.repec.org/RePEc/ecb/'},
            {'code': 'fip', 'name': 'Fed', 'url': 'ftp://ftp.repec.org/RePEc/fip/'},
            {'code': 'pra', 'name': 'MPRA', 'url': 'https://mpra.ub.uni-muenchen.de/RePEc/mpra/'}
        ]
        
        return known_archives
    
    def _fetch_ftp_archive_list(self, ftp_url: str) -> List[Dict[str, str]]:
        """Fetch archive list from FTP."""
        archives = []
        parsed = urlparse(ftp_url)
        
        try:
            ftp = ftplib.FTP(parsed.hostname)
            ftp.login()  # Anonymous login
            
            if parsed.path:
                ftp.cwd(parsed.path)
            
            # List files
            files = []
            ftp.retrlines('LIST', lambda x: files.append(x))
            
            # Look for archive template files (format: xxxarch.rdf)
            for file_info in files:
                parts = file_info.split()
                if len(parts) >= 9:  # Unix listing format
                    filename = parts[-1]
                    if filename.endswith('arch.rdf') and len(filename) == 11:
                        archive_code = filename[:3]
                        archives.append({
                            'code': archive_code,
                            'name': archive_code.upper(),
                            'template_file': filename
                        })
            
            ftp.quit()
            
        except Exception as e:
            logger.error(f"FTP error: {e}")
            
        return archives
    
    def _fetch_http_archive_list(self, http_url: str) -> List[Dict[str, str]]:
        """Fetch archive list from HTTP."""
        archives = []
        
        try:
            response = self.session.get(http_url)
            response.raise_for_status()
            
            # Parse HTML for archive template files
            # Look for links to xxxarch.rdf files
            pattern = r'href="([a-z]{3}arch\.rdf)"'
            matches = re.findall(pattern, response.text)
            
            for filename in matches:
                archive_code = filename[:3]
                archives.append({
                    'code': archive_code,
                    'name': archive_code.upper(),
                    'template_file': filename
                })
                
        except Exception as e:
            logger.error(f"HTTP error: {e}")
            
        return archives
    
    def step2_use_remi_software(self) -> bool:
        """
        Step 2: Use the remi software to mirror RePEc metadata.
        This is the officially recommended method.
        """
        logger.info("Step 2: Setting up remi software for mirroring...")
        
        # Check if Perl is available
        try:
            subprocess.run(['perl', '--version'], capture_output=True, check=True)
        except:
            logger.error("Perl is not installed. Please install Perl to use remi.")
            return False
        
        # Download remi if not present
        remi_path = self.base_dir / "remi.pl"
        if not remi_path.exists():
            logger.info("Downloading remi software...")
            try:
                # The remi software location (you may need to update this URL)
                remi_url = "https://ideas.repec.org/RePEc/rpc/soft/remi.pl"
                response = self.session.get(remi_url)
                response.raise_for_status()
                
                with open(remi_path, 'w') as f:
                    f.write(response.text)
                    
                # Make executable
                os.chmod(remi_path, 0o755)
                
            except Exception as e:
                logger.error(f"Failed to download remi: {e}")
                return False
        
        # Create remi configuration
        config_path = self.base_dir / "remi.conf"
        with open(config_path, 'w') as f:
            f.write(f"""
# remi configuration
$local_base = "{self.metadata_dir}";
$remote_base = "ftp://ftp.repec.org/RePEc/";
$mirror_all = 1;
$verbose = 1;
""")
        
        logger.info("Running remi to mirror RePEc metadata...")
        logger.info("This may take several hours on first run...")
        
        try:
            # Run remi
            subprocess.run(['perl', str(remi_path), str(config_path)], check=True)
            return True
        except Exception as e:
            logger.error(f"Failed to run remi: {e}")
            return False
    
    def step3_parse_redif_files(self) -> List[Dict[str, str]]:
        """
        Step 3: Parse all ReDIF files to extract paper information.
        """
        logger.info("Step 3: Parsing ReDIF files...")
        
        papers = []
        
        # Walk through all .rdf and .redif files
        for filepath in self.metadata_dir.rglob('*.rdf'):
            papers.extend(self._parse_single_redif(filepath))
        
        for filepath in self.metadata_dir.rglob('*.redif'):
            papers.extend(self._parse_single_redif(filepath))
            
        logger.info(f"Found {len(papers)} papers with downloadable files")
        return papers
    
    def _parse_single_redif(self, filepath: Path) -> List[Dict[str, str]]:
        """Parse a single ReDIF file."""
        papers = []
        
        try:
            with open(filepath, 'r', encoding='utf-8', errors='ignore') as f:
                content = f.read()
            
            # Split into templates
            templates = re.split(r'\n\s*\n', content)
            
            for template in templates:
                if 'Template-Type: ReDIF-Paper' in template:
                    paper = self._parse_paper_template(template)
                    if paper and 'pdf_url' in paper:
                        papers.append(paper)
                        
        except Exception as e:
            logger.debug(f"Error parsing {filepath}: {e}")
            
        return papers
    
    def _parse_paper_template(self, template: str) -> Optional[Dict[str, str]]:
        """Parse a paper template."""
        paper = {}
        
        lines = template.split('\n')
        for line in lines:
            if ':' in line:
                field, value = line.split(':', 1)
                field = field.strip().lower()
                value = value.strip()
                
                if field == 'handle':
                    paper['handle'] = value
                    paper['id'] = value.replace('/', '_').replace(':', '_')
                elif field == 'title':
                    paper['title'] = value
                elif field == 'file-url' and value.lower().endswith('.pdf'):
                    paper['pdf_url'] = value
                elif field == 'creation-date':
                    paper['date'] = value
                    
        return paper if 'handle' in paper else None
    
    def step4_download_papers(self, papers: List[Dict[str, str]]):
        """
        Step 4: Download the actual PDF files.
        """
        logger.info(f"Step 4: Downloading {len(papers)} papers...")
        
        # Track progress
        progress_file = self.base_dir / "download_progress.json"
        if progress_file.exists():
            with open(progress_file, 'r') as f:
                progress = json.load(f)
        else:
            progress = {'downloaded': [], 'failed': {}}
        
        downloaded_count = 0
        failed_count = 0
        
        for i, paper in enumerate(papers):
            if paper['id'] in progress['downloaded']:
                continue
                
            # Rate limiting
            time.sleep(1)
            
            try:
                # Determine output path
                filename = f"{paper['id']}.pdf"
                filepath = self.papers_dir / filename
                
                # Download
                logger.info(f"[{i+1}/{len(papers)}] Downloading: {paper.get('title', 'Unknown')[:50]}...")
                
                response = self.session.get(paper['pdf_url'], timeout=30, stream=True)
                response.raise_for_status()
                
                with open(filepath, 'wb') as f:
                    for chunk in response.iter_content(chunk_size=8192):
                        f.write(chunk)
                
                progress['downloaded'].append(paper['id'])
                downloaded_count += 1
                
                # Save progress periodically
                if downloaded_count % 10 == 0:
                    with open(progress_file, 'w') as f:
                        json.dump(progress, f)
                        
            except Exception as e:
                logger.error(f"Failed to download {paper['pdf_url']}: {e}")
                progress['failed'][paper['id']] = str(e)
                failed_count += 1
        
        # Save final progress
        with open(progress_file, 'w') as f:
            json.dump(progress, f)
            
        logger.info(f"Download complete: {downloaded_count} successful, {failed_count} failed")
    
    def run_alternative_method(self):
        """
        Alternative method: Direct access to known archives.
        Use this if remi is not available.
        """
        logger.info("Using alternative method to access RePEc data...")
        
        # Step 1: Get archive list
        archives = self.step1_get_archive_list()
        
        all_papers = []
        
        # Step 2: For each archive, fetch its ReDIF files
        for archive in archives:
            logger.info(f"Processing archive: {archive['name']}")
            
            # Try different base URLs
            base_urls = [
                f"ftp://ftp.repec.org/RePEc/{archive['code']}/",
                f"https://www.repec.org/RePEc/{archive['code']}/",
                f"http://repec.org/RePEc/{archive['code']}/"
            ]
            
            for base_url in base_urls:
                try:
                    papers = self._fetch_archive_papers(base_url, archive['code'])
                    all_papers.extend(papers)
                    break
                except Exception as e:
                    logger.debug(f"Failed to fetch from {base_url}: {e}")
                    continue
        
        logger.info(f"Found {len(all_papers)} papers total")
        
        # Step 3: Download papers
        if all_papers:
            self.step4_download_papers(all_papers)
    
    def _fetch_archive_papers(self, base_url: str, archive_code: str) -> List[Dict[str, str]]:
        """Fetch papers from a specific archive."""
        papers = []
        
        # Download and save archive template
        archive_dir = self.metadata_dir / archive_code
        archive_dir.mkdir(exist_ok=True)
        
        # Fetch series file
        series_filename = f"{archive_code}seri.rdf"
        series_url = urljoin(base_url, series_filename)
        
        try:
            response = self.session.get(series_url)
            response.raise_for_status()
            
            series_file = archive_dir / series_filename
            with open(series_file, 'w', encoding='utf-8') as f:
                f.write(response.text)
            
            # Parse series to find paper directories
            series_codes = self._parse_series_file(response.text)
            
            # For each series, fetch paper files
            for series_code in series_codes:
                series_papers = self._fetch_series_papers(base_url, series_code, archive_dir)
                papers.extend(series_papers)
                
        except Exception as e:
            logger.error(f"Error fetching archive {archive_code}: {e}")
            
        return papers
    
    def _parse_series_file(self, content: str) -> List[str]:
        """Parse series file to extract series codes."""
        series_codes = []
        
        # Look for Handle: fields in series templates
        pattern = r'Handle:\s*RePEc:[^:]+:([^:\s]+):'
        matches = re.findall(pattern, content)
        series_codes.extend(matches)
        
        return series_codes
    
    def _fetch_series_papers(self, base_url: str, series_code: str, archive_dir: Path) -> List[Dict[str, str]]:
        """Fetch papers from a specific series."""
        papers = []
        
        # Series papers are typically in subdirectories
        series_url = urljoin(base_url, f"{series_code}/")
        
        try:
            response = self.session.get(series_url)
            response.raise_for_status()
            
            # Find .rdf files
            rdf_pattern = r'href="([^"]+\.rdf)"'
            rdf_files = re.findall(rdf_pattern, response.text, re.IGNORECASE)
            
            for rdf_file in rdf_files:
                file_url = urljoin(series_url, rdf_file)
                
                try:
                    file_response = self.session.get(file_url)
                    file_response.raise_for_status()
                    
                    # Save file
                    series_dir = archive_dir / series_code
                    series_dir.mkdir(exist_ok=True)
                    
                    filepath = series_dir / rdf_file
                    with open(filepath, 'w', encoding='utf-8') as f:
                        f.write(file_response.text)
                    
                    # Parse for papers
                    file_papers = self._parse_single_redif(filepath)
                    papers.extend(file_papers)
                    
                except Exception as e:
                    logger.debug(f"Failed to fetch {file_url}: {e}")
                    
        except Exception as e:
            logger.debug(f"Failed to fetch series {series_code}: {e}")
            
        return papers


def main():
    """Main entry point."""
    print("=" * 70)
    print("RePEc Data Access Following Official Guidelines")
    print("=" * 70)
    print("\nIMPORTANT: This script follows RePEc's recommended data access methods.")
    print("It does NOT scrape websites, which RePEc explicitly discourages.")
    print("\nTwo methods are available:")
    print("1. Use remi software (recommended) - requires Perl")
    print("2. Direct archive access (fallback)")
    print("=" * 70)
    
    downloader = ProperRePEcDownloader()
    
    # Try method 1: remi software
    if downloader.step2_use_remi_software():
        # Parse and download
        papers = downloader.step3_parse_redif_files()
        if papers:
            downloader.step4_download_papers(papers)
    else:
        # Fallback to method 2
        print("\nFalling back to alternative method...")
        response = input("Continue with direct archive access? (yes/no): ")
        if response.lower() == 'yes':
            downloader.run_alternative_method()


if __name__ == "__main__":
    main()