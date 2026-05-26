import os

output_file = "consolidated_strategy_code.txt"

with open(output_file, "w") as out_f:
    for root, dirs, files in os.walk("."):
        if "venv" in root or "dhan_scalper.egg-info" in root:
            continue
        for file in sorted(files):
            if file.endswith(".py"):
                filepath = os.path.join(root, file)
                out_f.write(f"\n\n=========================================================================\n")
                out_f.write(f"=== File: {filepath}\n")
                out_f.write(f"=========================================================================\n\n")
                with open(filepath, "r") as in_f:
                    out_f.write(in_f.read())

print(f"Successfully consolidated to {output_file}")
