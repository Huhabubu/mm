"""Change only presentation here; no data processing."""
RC = {
    "font.family": "sans-serif",
    "font.sans-serif": ["Noto Sans CJK SC", "DejaVu Sans"],
    "axes.unicode_minus": False,
    "font.size": 10,
    "axes.spines.top": False,
    "axes.spines.right": False,
    "svg.fonttype": "none",
    "pdf.fonttype": 42,
    "figure.facecolor": "white",
}
# Map original palette to any preferred palette, e.g. "#1f77b4": "#0072B2".
COLOR_OVERRIDES = {}
DPI = 180
FORMATS = ("png", "svg", "pdf")
def color(original):
    return COLOR_OVERRIDES.get(original, original)
