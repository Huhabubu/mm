"""论文图件的统一样式；不改变统计数据。"""
import matplotlib.font_manager as fm

FONT = "Noto Sans CJK SC"
RC = {
    "font.family": "sans-serif",
    "font.sans-serif": [FONT, "Microsoft YaHei", "PingFang SC", "SimHei"],
    "mathtext.fontset": "stix",
    "axes.unicode_minus": False,
    "font.size": 11,
    "axes.labelsize": 11,
    "axes.titlesize": 12,
    "axes.spines.top": False,
    "axes.spines.right": False,
    "svg.fonttype": "path",
    "pdf.fonttype": 42,
    "figure.facecolor": "white",
    "axes.facecolor": "white",
    "axes.grid": True,
    "grid.alpha": .18,
    "grid.linewidth": .6,
    "legend.frameon": False,
    "legend.fontsize": 10,
    "savefig.facecolor": "white",
}
COLOR_OVERRIDES = {
    "#1f77b4": "#0072B2", "#d62728": "#C53B38",
    "#2ca02c": "#268578", "#9467bd": "#7655A6",
    "#ff7f0e": "#C47A15", "#0ea5e9": "#56A5D8",
    "#14b8a6": "#4B9274",
}
DPI = 220
FORMATS = ("png", "svg", "pdf")
NAMES = {
    "glft": "基准 GLFT", "both_1p0": "双边平移",
    "defensive_1p0": "单侧防御外移", "risk_side_pause": "风险侧暂停",
    "reverse_direction": "反向平移", "random_direction": "随机方向",
    "random_direction_10seed_mean": "随机方向（10种子均值）",
    "symmetric_widen": "无方向对称外移",
    "both_side_pause": "真实信号双边暂停",
    "random_time_pause": "随机时点双边暂停",
    "random_time_pause_10seed_mean": "随机时点双边暂停（10种子均值）",
}
def color(original):
    return COLOR_OVERRIDES.get(original, original)

def require_chinese_font():
    # Explicitly fail rather than quietly fall back to a font without Chinese glyphs.
    for name in RC["font.sans-serif"]:
        try:
            path = fm.findfont(fm.FontProperties(family=[name]), fallback_to_default=False)
        except ValueError:
            continue
        font = fm.get_font(path)
        if all(font.get_char_index(ord(c)) for c in "基准双边单侧防御风险暂停异常价差"):
            RC["font.sans-serif"] = [name]
            print("Chinese font:", name, path)
            return
    raise RuntimeError("Install Noto Sans CJK SC (Linux: fonts-noto-cjk).")
