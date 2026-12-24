"""Give towns and neighbourhoods the names drawn from ``citymap_evidence.py``.

    uv run python scripts/citymap_names.py <evidence.json> <out.json>

Names are written by hand from the evidence; a place with nothing of its own gets none.
Numbers are the places' numbers in the evidence of edition 2026-12-23h. The output keeps
the evidence beside each name, so a reader can check it.
"""

import json
import sys
from pathlib import Path

TOWNS = """
0 Midtown|1 Rainyside|2 Oyasumi Bay/おやすみ湾|3 Club District|4 Omoide/思い出町
5 Hub Central|6 Horror Hollow|7 Winterton|8 Bedroom Point|9 Furry Harbor
10 Korea Town/한국마을|11 Beachside|12 Pinewood|13 Hangout Hills
14 Roleplay City|15 Exhibition Park/展示公園|16 Fursona Point|17 Voidfields
18 Japan Plaza/集会広場|19 Afterdark|20 Sakura Coast/桜海岸|21 Airfield Island
22 Bar Street/酒場横丁|23 Cuddle Cove|24 Avatar Exchange|25 Galactic Outpost
26 Speedway|27 Fitting Rooms/試着街|28 Apartment Row|29 Testlands|30 Game Island
31 Chinese Quarter/中文区|32 Avatar City|33 Gallery Row|34 Pizzeria Flats
35 Box Hill
"""
HOODS = """
49 Aquarium Pier/海の部屋|108 Nemune/ねむね|2 Rave Yards|35 Tavern Corner
45 Clubgate|102 Visualizer Alley|69 Kissaten Lane/喫茶通り|130 Rainy Night
152 Hotel Row|40 Dance Stage/ダンス広場|22 The Backrooms|96 Maze End
105 Tiny City|4 Christmas Market|21 Heya/お部屋|78 Coffee Dock
66 Bar Alley/바 골목|14 Ocean Front|61 Billiard Hall|86 Poolrooms
122 Vaporwave Strip|126 Garage Row|15 Forest Camp|55 Starfield
20 Roleplay Downtown|33 Green Hill|59 Fort Training
77 Photoscan Kyoto/フォトグラメトリ|84 Birthday Square/誕生日会
87 Music Video Stage|150 Party Room|42 Photo Gallery/写真展
64 Assembly Hall/集会場|16 Love Nest|125 Hotel Hazbin
44 Seaside Sleepers/海辺の家|13 Flight Line|68 Party Games
31 Cocktail Row/カクテル通り|39 Pink Rooms|101 Dreamtime|43 Avatar Lounge
75 Meme Market|93 Quest Side|92 Avatar Houses|97 Mirror Market|29 Star Wars Base
50 Space Station|76 PvP Arena|89 Shipyard|26 Racetrack|62 Udon Workshop
111 Vket Winter|118 Kart Track|139 Music Quiz|146 Vket Summer
23 Sample Avenue/サンプル通り|63 Riddle Gate/謎解き門|65 Riddle Town/謎解き町
110 Avatar Testing|103 Model Rooms/模型房|47 Loft Towers|71 Mirror Lofts
70 Recreation Rooms|60 Cinema Row|113 Spawn Boxes|119 Mirror Hall|144 Dorms
135 Tesuto/テスト|121 Landmark Scans|141 Test Site/测试|117 Mapa Teste
129 Wrestling Ring|52 Battlegrounds|46 Board Game Club|54 Idle Farms
48 Card Tables/カードゲーム|107 Dice House/주사위|67 Xiaowu/小屋|74 Casita
83 Home Sweet Home|85 Ouchi/おうち|82 Xiaowo/小窝|95 Hauseu/하우스|112 Hometown
104 First Maps/第一张地图|120 Anmian/安眠居|128 Photo Street/照片街
131 Family House/家族の家|132 Coffee Street/咖啡街|134 Theatre Square/舞台
138 KTV Street/影音街|116 Cabin Lake|136 Newcomers' Village/新手村
148 Hideaway/隠れ家|160 Model Dorm/模型小区|88 Anime Avatars|79 FNAF Avatars
91 Hero Academy|123 Spartan Base|137 Clone Barracks|56 Meeting Rooms
72 Work in Progress|73 Museum Mile|80 Blockland|94 Lidar Rooms|99 Splat Studio
37 Freddy's|27 The Box|53 First Homes|98 Casa
"""


def read(text):
    out = {}
    for item in text.replace("\n", "|").split("|"):
        if item.strip():
            k, name = item.strip().split(" ", 1)
            if int(k) in out:
                raise ValueError(f"two names for {k}")
            out[int(k)] = [*name.split("/"), ""][:2]
    return out


def main():
    places = json.loads(Path(sys.argv[1]).read_text())
    names = {"town": read(TOWNS), "hood": read(HOODS)}
    out = []
    for p in places:
        got = names[p["kind"]].pop(p["k"], None)
        if got:
            why = p["beside_town"][:4] if p["kind"] == "hood" else p["terms"][:6]
            rec = {"name": got[0], "local": got[1], "kind": p["kind"], "at": p["at"]}
            rec |= {"k": p["k"], "worlds": p["worlds"], "scripts": p["scripts"]}
            out.append(rec | {"why": why, "top": p["top"][:3]})
    if any(names.values()):
        raise ValueError(f"names without a place: {names}")
    lines = ",\n".join(json.dumps(r, ensure_ascii=False) for r in out)
    Path(sys.argv[2]).write_text(f"[\n{lines}\n]\n")
    print(len(out), "names")


if __name__ == "__main__":
    main()
