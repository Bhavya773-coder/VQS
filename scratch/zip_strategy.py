import os
import zipfile

def create_zip(output_filename, source_dir):
    include_dirs = ['core', 'strategies', 'execution', 'risk', 'utils']
    include_files = ['main.py', 'update_token.py', 'requirements.txt', '.env.example', 'pyproject.toml', 'README.md']
    
    with zipfile.ZipFile(output_filename, 'w', zipfile.ZIP_DEFLATED) as zipf:
        # Add root files
        for f in include_files:
            path = os.path.join(source_dir, f)
            if os.path.exists(path):
                zipf.write(path, f)
        
        # Add directories
        for d in include_dirs:
            dir_path = os.path.join(source_dir, d)
            if os.path.exists(dir_path):
                for root, dirs, files in os.walk(dir_path):
                    if '__pycache__' in dirs:
                        dirs.remove('__pycache__')
                    for file in files:
                        if file.endswith('.py'):
                            file_path = os.path.join(root, file)
                            arcname = os.path.relpath(file_path, source_dir)
                            zipf.write(file_path, arcname)

if __name__ == "__main__":
    create_zip('dhan_scalper_strategy_structured.zip', '.')
    print("Zip created successfully.")
