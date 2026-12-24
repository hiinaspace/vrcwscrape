"""Record the map beta frame by frame: the page's clock is stepped by hand, so every frame is on time and fully loaded.
usage: uv run --no-project --with playwright python record.py OUT_DIR FPS CHROME
then: ffmpeg -framerate FPS -i OUT_DIR/f%05d.jpg -c:v libx264 -crf 8 -pix_fmt yuv420p clip.mp4; fit4 clip.mp4 --no-audio --full-grid"""

import math
import os
import sys
import time
from playwright.sync_api import sync_playwright

out, FPS, chrome = sys.argv[1], int(sys.argv[2]), sys.argv[3]
BASE = "https://worldsearch-test.hiina.space/"
W, H, K = 1280, 720, 1.5
os.makedirs(out)
open(out + "/CACHEDIR.TAG", "w").write("Signature: 8a477f597d28d172789f06886806bc55\n")
CURSOR = """()=>{const c=document.createElement('div');c.id='__cur';c.style.cssText='position:fixed;left:0;top:0;z-index:2147483647;pointer-events:none;will-change:transform';
c.innerHTML='<svg width="26" height="32" viewBox="-1 -1 18 24" style="filter:drop-shadow(0 1px 1.5px #0007)"><path d="M0 0V17L4.2 13.2 7.2 20 10 18.8 7 12.2H12.5Z" fill="#fff" stroke="#141418" stroke-width="1.2"/></svg>';
const r=document.createElement('div');r.id='__rip';r.style.cssText='position:fixed;z-index:2147483646;pointer-events:none;border:3px solid #ffb300;border-radius:50%;opacity:0;box-sizing:border-box';document.body.append(r,c);
window.__cursor=(x,y,a)=>{c.style.transform=`translate(${x}px,${y}px)`;if(a>=0&&a<1){const s=14+44*a;r.style.cssText+=`;left:${window.__rx-s/2}px;top:${window.__ry-s/2}px;width:${s}px;height:${s}px;opacity:${1-a}`}else r.style.opacity=0}}"""
with sync_playwright() as pw:
    b = pw.chromium.launch(
        executable_path=chrome,
        args=[
            "--headless=new",
            "--no-sandbox",
            "--hide-scrollbars",
            "--ignore-gpu-blocklist",
            "--use-angle=vulkan",
            "--enable-features=Vulkan",
        ],
    )

    def opened(q, clock):
        p = b.new_context(
            viewport={"width": W, "height": H}, device_scale_factor=K, bypass_csp=True
        ).new_page()
        if clock:
            p.clock.install()
        p.goto(BASE + q)
        p.wait_for_function("window.__map && window.__map.loaded()", timeout=60000)
        return p

    p = opened("?view=map", False)
    print(
        "gl",
        p.evaluate(
            "(()=>{const g=document.createElement('canvas').getContext('webgl2'),e=g.getExtension('WEBGL_debug_renderer_info');return g.getParameter(e?e.UNMASKED_RENDERER_WEBGL:g.RENDERER)})()"
        ),
    )
    wid = p.evaluate(
        "async()=>(await window.vrcwSearch.query({q:'japan shrine',sort:'relevance',limit:1})).ids[0]"
    )
    p.close()
    p = opened(f"?view=map&world={wid}", False)
    p.wait_for_timeout(3500)
    home = p.evaluate(
        "(()=>{const f=window.__map.getSource('picked')._data;const g=(f.geojson||f).features.find(x=>x.properties.self);return g.geometry.coordinates})()"
    )
    print("target", wid, home)
    p.close()
    p = opened("?view=map", True)
    p.wait_for_timeout(1500)
    p.evaluate(CURSOR)
    p.clock.pause_at(p.evaluate("Date.now()") + 1000)
    st = dict(x=760.0, y=560.0, click=9.0, n=0, ms=0.0)
    marks = []

    def frame():
        st["n"] += 1
        t = st["n"] * 1000 / FPS
        step = round(t - st["ms"])
        st["ms"] += step
        st["click"] += 1 / FPS
        p.clock.run_for(step)
        for _ in range(60):
            if p.evaluate("window.__map.areTilesLoaded()"):
                break
            time.sleep(0.03)
        p.evaluate(
            "([x,y,a])=>window.__cursor(x,y,a)", [st["x"], st["y"], st["click"] / 0.45]
        )
        p.screenshot(path=f"{out}/f{st['n']:05d}.jpg", type="jpeg", quality=96)

    def hold(s):
        for _ in range(max(1, round(s * FPS))):
            frame()

    def move(x, y, dur=None):
        x0, y0 = st["x"], st["y"]
        d = math.hypot(x - x0, y - y0)
        dur = dur or min(1.0, 0.3 + d / 1500)
        n = max(2, round(dur * FPS))
        for i in range(1, n + 1):
            s = i / n
            e = 10 * s**3 - 15 * s**4 + 6 * s**5
            bow = 0.05 * math.sin(math.pi * e) if d > 200 else 0
            st["x"], st["y"] = (
                x0 + (x - x0) * e - (y - y0) * bow,
                y0 + (y - y0) * e + (x - x0) * bow,
            )
            p.mouse.move(st["x"], st["y"])
            frame()

    def click():
        p.evaluate("([x,y])=>{window.__rx=x;window.__ry=y}", [st["x"], st["y"]])
        st["click"] = 0
        p.mouse.click(st["x"], st["y"])
        time.sleep(0.4)

    def el(sel, dx=0.5):
        spot = p.locator(sel).first
        bb = spot.bounding_box()
        move(bb["x"] + bb["width"] * dx, bb["y"] + bb["height"] / 2)
        hold(0.12)
        click()

    def zoom(z, dur, around=None):
        p.evaluate(
            "([z,d,a])=>window.__map.easeTo({zoom:z,duration:d,...(a?{around:a}:{}),easing:s=>10*s**3-15*s**4+6*s**5,essential:true})",
            [z, dur * 1000, around],
        )
        hold(dur)

    def at(c):
        return p.evaluate(
            "(c)=>{const m=window.__map,q=m.project(c),r=m.getContainer().getBoundingClientRect();return [q.x+r.x,q.y+r.y]}",
            c,
        )

    def mark(n):
        marks.append((n, st["n"]))
        print(n, st["n"], round(st["n"] / FPS, 1), flush=True)

    t0 = time.time()
    mark("whole map")
    hold(1.2)
    move(*at(home))
    hold(0.2)
    mark("zoom to town")
    zoom(12.4, 2.4, home)
    hold(1.0)
    mark("zoom to street")
    zoom(16.2, 2.4, home)
    hold(1.0)
    mark("open world")
    x, y = at(home)
    move(x, y, 0.3)
    click()
    hold(2.4)
    mark("similar around")
    zoom(13.6, 1.6)
    hold(1.4)
    mark("fly to similar")
    move(300, 430)
    pane = p.locator("#detail").first
    far = pane.evaluate(
        "e=>{const l=e.querySelector('[data-testid=similar-list] li[data-id]:nth-child(3)').getBoundingClientRect();window.__pane=[e,...e.querySelectorAll('*')].find(x=>x.scrollHeight>x.clientHeight+50&&/auto|scroll/.test(getComputedStyle(x).overflowY));return l.top-260}"
    )
    n = max(2, round(1.1 * FPS))
    for i in range(1, n + 1):
        s = i / n
        p.evaluate(
            "y=>window.__pane.scrollTop=y", far * (10 * s**3 - 15 * s**4 + 6 * s**5)
        )
        frame()
    hold(0.5)
    el("[data-testid=similar-list] li[data-id]:nth-child(3) .stitle", 0.4)
    hold(3.2)
    mark("search")
    el(".dhead .back")
    hold(0.4)
    el("#q", 0.3)
    hold(0.2)
    for ch in "cafe":
        p.keyboard.type(ch)
        hold(0.13)
    time.sleep(1)
    hold(0.8)
    zoom(9.6, 2.4)
    hold(1.4)
    mark("list and back")
    el("[data-testid=view-list]")
    time.sleep(0.5)
    hold(1.8)
    el("[data-testid=view-map]")
    hold(1.0)
    mark("close sidebar")
    el("#side-toggle")
    hold(0.9)
    mark("end")
    busy = p.evaluate(
        "(()=>{const f=window.__map.getSource('found')._data,c={};let best=[0];for(const g of (f.geojson||f).features){const [x,y]=g.geometry.coordinates,k=Math.round(x/.006)+','+Math.round(y/.006),b=c[k]??=[0,0,0];b[0]++;b[1]+=x;b[2]+=y;if(b[0]>best[0])best=b}return [best[1]/best[0],best[2]/best[0]]})()"
    )
    move(*at(busy))
    zoom(14.6, 3.2, busy)
    hold(2.0)
    mark("stop")
    print(f"{st['n']} frames in {time.time() - t0:.0f}s")
    b.close()
