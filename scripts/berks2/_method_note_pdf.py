import sys, subprocess, markdown
src, html_out, pdf_out = sys.argv[1:4]
body = markdown.markdown(open(src, encoding="utf-8").read(), extensions=["tables", "fenced_code"])
css = """
body{font-family:Calibri,Arial,sans-serif;font-size:10.5pt;line-height:1.32;color:#111;margin:0}
h1{font-size:15pt;margin:0 0 2pt} h2{font-size:11.5pt;margin:9pt 0 3pt;border-bottom:1px solid #999}
p{margin:3pt 0} ul,ol{margin:2pt 0 2pt 16pt;padding:0} li{margin:1pt 0}
table{border-collapse:collapse;width:100%;margin:4pt 0;font-size:9.8pt}
th,td{border:1px solid #bbb;padding:2pt 4pt;vertical-align:top;text-align:left}
th{background:#eee} pre{background:#f4f4f4;padding:3pt 6pt;margin:3pt 0;font-size:10.5pt}
code{font-family:Consolas,monospace;font-size:9pt} pre code{font-size:10.5pt}
"""
open(html_out, "w", encoding="utf-8").write(
    f"<!DOCTYPE html><html><head><meta charset='utf-8'><style>{css}</style></head><body>{body}</body></html>")
subprocess.run([r"C:\Program Files\wkhtmltopdf\bin\wkhtmltopdf.exe", "--quiet", "--disable-smart-shrinking", "--page-size", "Letter",
                "-T", "14mm", "-B", "14mm", "-L", "16mm", "-R", "16mm", "--enable-local-file-access",
                html_out, pdf_out], check=True)
from pypdf import PdfReader
print("pages:", len(PdfReader(pdf_out).pages))
