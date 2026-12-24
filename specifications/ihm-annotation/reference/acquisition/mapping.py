# -*- coding: utf-8 -*-
"""Mapping FR (libellés COG pays/territoires) → source géométrique.

Convention : chaque libellé est mappé vers soit un nom CShapes 2.1 exact
(soit `None` = pas de source propre → builder `none` + needs_review), soit
une source curée. La confiance et la note documentent l'approximation.

Pour les entités CShapes multi-spans, la sélection du span se fait par
**intersection temporelle maximale** avec la période COG (règle documentée,
aucune invention) — voir build_spec.py.

Niveaux de confiance :
  high   — nom de pays direct, frontières stables ou span CShapes clair ;
  medium — correspondance historique établie mais nuance (période, homonymie) ;
  low    — correspondance incertaine ou entité absente de CShapes (best guess).
"""

# ---------------------------------------------------------------------------
# Libellés historiques SANS ISO → nom CShapes 2.1 (ou None)
# Format : label -> (cshapes_name | None, confiance, note)
# `None` = aucun span CShapes propre → builder `none`, needs_review.
# ---------------------------------------------------------------------------
HISTORICAL_MAP = {
    # --- Europe de l'Ouest / Nord ---
    "Allemagne de l’Est": ("German Democratic Republic", "high",
        "RDA = German Democratic Republic (gw 265)."),
    "Allemagne de l’Ouest": ("German Federal Republic", "high",
        "RFA = German Federal Republic (gw 260)."),
    "Allemagne": ("Germany (Prussia)", "low",
        "1943-1949 : Allemagne nazie + occupation alliée. CShapes ne modélise "
        "pas l'occupation 1945-1949 comme entité unique (RFA/RDA dès 1945/1949) ; "
        "« Germany (Prussia) » (gw 255) ne couvre que 1943-1945. Approximation "
        "partielle — à arbitrer en IHM."),
    "Autriche": ("Austria", "medium",
        "1943-1945 : l'Autriche était annexée par l'Allemagne (Ostmark) mais le "
        "COG la traite comme entité distincte jusqu'en 1945 ; CShapes « Austria » "
        "(gw 305) la continue 1919→2023 sans modéliser l'annexion. Cohérent avec "
        "la lecture COG, nuance documentée."),
    "Belgique": None,  # non présent dans l'historique-ISO (actuel)
    "Bulgarie": ("Bulgaria", "high", "Bulgarie = Bulgaria (gw 355)."),
    "Croatie": ("Croatia", "high",
        "Croatie 1943-1945 = État indépendant croate (ustache) sous protection "
        "axe ; CShapes « Croatia » (gw 344) n'a de span que depuis le "
        "26.04.1992 — la NDH n'est pas modélisée → repli none documenté. "
        "ND : le COG ne la distingue pas de la Yougoslavie pour cette "
        "période."),
    "Espagne": ("Spain", "high", "Espagne = Spain (gw 630), franquisme 1943-1975."),
    "États-Unis": ("United States of America", "high",
        "États-Unis = United States of America (gw 2)."),
    "France": None,  # actuel (pas dans historique-ISO)
    "Grèce": ("Greece", "high", "Grèce = Greece (gw 350)."),
    "Islande": ("Iceland", "high", "Islande = Iceland (gw 395) ; indépendance 1944."),
    "Irlande": None,
    "Italie": ("Italy/Sardinia", "high",
        "Italie 1943-1946 = Royaume d'Italie (savoiе) ; CShapes « Italy/Sardinia » "
        "(gw 325)."),
    "Luxembourg": None,
    "Pays-Bas": None,
    "Norvège": None,
    "Pologne": ("Poland", "high", "Pologne = Poland (gw 290)."),
    "Portugal": None,
    "Royaume-Uni": None,
    "Suisse": None,
    "Turquie d’Europe": ("Turkey (Ottoman Empire)", "low",
        "« Turquie d'Europe » = partie européenne ; CShapes « Turkey (Ottoman "
        "Empire) » (gw 640) couvre la Turquie entière. Sur-ensemble — nuance "
        "documentée, à arbitrer en IHM."),

    # --- Europe de l'Est ---
    "Albanie": ("Albania", "high", "Albanie = Albania (gw 339)."),
    "Bosnie-Herzégovine": ("Bosnia-Herzegovina", "high",
        "Bosnie-Herzégovine = Bosnia-Herzegovina (gw 346) ; 1943-1945 (yougoslave) "
        "et 1992-1995 (guerre). CShapes : span unique depuis 26.04.1992 — la "
        "période 1943-1945 n'est pas modélisée → repli none documenté."),
    "Tchécoslovaquie": ("Czechoslovakia", "high",
        "Tchécoslovaquie = Czechoslovakia (gw 315)."),
    "Tchéquie": ("Czech Republic", "high", "Tchéquie = Czech Republic (gw 351)."),
    "Hongrie": ("Hungary", "high", "Hongrie = Hungary (gw 310)."),
    "Roumanie": ("Rumania", "high", "Roumanie = Rumania (gw 360)."),
    "Bulgarie ": ("Bulgaria", "high", ""),
    "Yougoslavie": ("Yugoslavia", "high",
        "Yougoslavie = Yugoslavia (gw 345) ; SFRY 1945-1992, FRY 1992-2003."),
    "Serbie": ("Serbia", "high",
        "Serbie = Serbia (gw 340) ; spans 1885-1918 et 2006-présent. La "
        "période 1943-1945 (gouvernement d'occupation) n'est pas modélisée → "
        "repli none documenté."),
    "Serbie-et-Monténégro": ("Yugoslavia", "low",
        "2003-2006 : Yougoslavie (FRY puis Serbie-et-Monténégro). CShapes n'a pas "
        "d'entité « Serbie-et-Monténégro » ; « Yugoslavia » (gw 345) span "
        "26.04.1992→01.06.2006 la couvre. Homonymie à arbitrer."),
    "Monténégro": ("Montenegro", "medium",
        "Monténégro 1943-1945 (occupation italienne/allemande) ; CShapes "
        "« Montenegro » (gw 341) n'a pas de span 1943-1945 (indépendance 2006). "
        "Aucun span ne couvre la période → voir needs_review."),
    "Slovaquie": ("Slovakia", "medium",
        "Slovaquie 1943-1945 = République slovaque (État client allemand). "
        "CShapes « Slovakia » (gw 317) n'a de span que depuis 1992 ; la "
        "République slovaque 1939-1945 n'y est pas une entité distincte "
        "(seule la Tchécoslovaquie gw 315 couvre 1938-1945 — l'assigner à la "
        "Slovaquie dupliquerait le territoire des lignes Bohème/Moravie) → "
        "repli none documenté."),
    "Bohème": (None, "low",
        "1943-1945 : Protectorat de Bohême-Moravie (territoire allemand). CShapes "
        "n'a pas d'entité « Bohemia » distincte (fusionnée dans Tchécoslovaquie / "
        "Allemagne). Pas de source propre → none."),
    "Moravie": (None, "low",
        "1943-1945 : Protectorat de Bohême-Moravie. Pas d'entité CShapes distincte "
        "→ none."),
    "Ukraine": ("Ukraine", "high", "Ukraine = Ukraine (gw 369)."),
    "Estonie": None, "Lettonie": None, "Lituanie": None,
    "Moldavie": None, "Biélorussie": None,
    "Géorgie": ("Georgia", "high", "Géorgie = Georgia (gw 353), 1991-1995."),
    "Arménie": None, "Azerbaïdjan": None,
    "Macédoine": ("Macedonia (FYROM/North Macedonia)", "high",
        "Macédoine = Macedonia (FYROM/North Macedonia), 1991-2019."),

    # --- Asie ---
    "Afghanistan": ("Afghanistan", "high", "Afghanistan = Afghanistan (gw 700)."),
    "Birmanie": ("Myanmar (Burma)", "high", "Birmanie = Myanmar (Burma) (gw 775)."),
    "Chine": ("China", "high", "Chine = China (gw 710) ; république 1943-1949."),
    "Chine nationaliste (Formose)": ("Taiwan", "medium",
        "1949-1985 : gouvernement nationaliste à Formose ; CShapes « Taiwu » "
        "(gw 713, span 07.12.1949→). Homonymie RPR/Chine à arbitrer."),
    "Corée": ("Korea", "high",
        "Corée 1945-1953 = entité unique COG (période de séparation après la "
        "fin du protectorat japonais). CShapes « Korea » (gw 730) se termine "
        "le 13.08.1945 — aucun span ne recouvre 1945-08-18→1953-01-01. CShapes "
        "modélise séparément Corée du Nord (gw 731) et Corée du Sud (gw 732) "
        "dès le 14.08.1945 ; les fusionner inventerait une frontière unifiée "
        "absente des sources → none + needs_review (arbitrage utilisateur)."),
    "Inde": ("India", "high", "Inde = India (gw 750), 1947-1961."),
    "Indes britanniques": ("India", "medium",
        "1943-1947 : India (British Raj) = CShapes « India » (gw 750) span "
        "avant partition 1947. Homonymie Inde post-1947 à arbitrer."),
    "Indonésie": ("Indonesia", "high", "Indonésie = Indonesia (gw 850)."),
    "Indes néerlandaises": ("Indonesia", "medium",
        "1943-1945 : Indes néerlandaises (Hindia Belanda) sous occupation "
        "japonaise ; CShapes « Indonesia » (gw 850). Anachronisme (le nom « Indonésie » "
        "date de 1945) — nuance documentée."),
    "Iran": ("Iran (Persia)", "high", "Iran = Iran (Persia) (gw 643)."),
    "Irak": ("Iraq", "high", "Irak = Iraq (gw 645), 1943-1958 (royaume)."),
    "Israël": None,
    "Japon": ("Japan", "high", "Japon = Japan (gw 740), 1943-1945."),
    "Jordanie": None,
    "Cambodge": None,  # actuel via former-colonies (98503, 1943-1953)
    "Laos": ("Laos", "high",
        "Laos 1953-1975 ; CShapes « Laos » (gw 812), span retenu par "
        "intersection temporelle maximale 30.04.1954→30.12.2023. ND : la "
        "période 1943-1953 relève de former-colonies (98505), d'où le code "
        "distinct 99241."),
    "Malaisie": ("Malaysia", "high", "Malaisie = Malaysia (gw 820)."),
    "Mongolie": ("Mongolia", "high", "Mongolie = Mongolia (gw 712)."),
    "Népal": ("Nepal", "high", "Népal = Nepal (gw 785)."),
    "Pakistan": ("Pakistan", "high", "Pakistan = Pakistan (gw 770)."),
    "Philippines": None,
    "Singapour": ("Singapore", "high", "Singapour = Singapore (gw 830)."),
    "Sri Lanka": None, "Ceylan": ("Sri Lanka (Ceylon)", "high",
        "Ceylan = Sri Lanka (Ceylon) (gw 780), 1947-1972."),
    "Thailande": None, "Thaïlande": None,
    "Vietnam du Nord": ("Vietnam, Democratic Republic of", "high",
        "Vietnam du Nord = Vietnam, Democratic Republic of (gw 816), 1954-1976."),
    "Vietnam du Sud": ("Vietnam, Republic of", "high",
        "Vietnam du Sud = Vietnam, Republic of (gw 832), 1954-1976."),
    "Mandchoukouo": (None, "low",
        "1943-1945 : Mandchoukouo (État fantôme japonais). Pas d'entité CShapes "
        "distincte (fusionnée dans China) → none."),
    "Tibet": None,
    "Bhoutan": None,
    "Bangladesh": None,
    "Bahrain": None, "Bahreïn": ("Bahrain", "high", "Bahreïn = Bahrain (gw 668)."),
    "Qatar": None, "Koweït": None, "Oman": None,
    "Arabie saoudite": None,
    "Émirats arabes unis": None,
    "Yémen": ("Yemen (Arab Republic of Yemen)", "low",
        "Yémen 1943-1962 = Royaume yéménite (imamat) ; CShapes « Yemen (Arab "
        "Republic of Yemen) » (gw 678) = Yémen du Nord post-1962. Anachronisme → "
        "arbitrer."),
    "Yémen du Nord": ("Yemen (Arab Republic of Yemen)", "medium",
        "Yémen du Nord 1962-1990 = République arabe du Yémen ; CShapes gw 678."),
    "Yémen du Sud": ("Yemen, People's Republic of", "high",
        "Yémen du Sud 1967-1990 = RDY ; CShapes « Yemen, People's Republic of »."),
    "Soudan anglo-égyptien, Kenya, Ouganda": (None, "low",
        "Groupement colonial COG (1943-1956) ; pas d'entité CShapes unique → none."),
    "Turkestan russe": (None, "low",
        "1943 (ponctuel) : Turkestan russe. Pas d'entité CShapes → none."),
    "Sibérie": (None, "low",
        "1943 (ponctuel) : Sibérie. Pas d'entité CShapes → none."),
    "Kamtchatcka": (None, "low",
        "1943 (ponctuel, 0 jour) : Kamtchatka. Pas d'entité CShapes → none."),
    "Bélouchistan": (None, "low",
        "1943-1947 : Bélouchistan (Khanat de Kalat ?). Pas d'entité CShapes "
        "distincte → none."),
    "Sri Lanka (Ceylon) ": ("Sri Lanka (Ceylon)", "high", ""),

    # --- Moyen-Orient ---
    "Syrie": ("Syria", "high", "Syrie = Syria (gw 652)."),
    "Liban": ("Lebanon", "high", "Liban = Lebanon (gw 660), 1943 (indépendance)."),
    "Transjordanie": ("Jordan", "medium",
        "Transjordanie 1943-1946 = émirat transjordanien ; CShapes « Jordan » "
        "(gw 663). Homonymie → arbitrer."),
    "Palestine": ("Palestine", "medium",
        "Palestine 1943-1988 ; CShapes « Palestine » (gw 665). Entité sensible, "
        "span avant 1948."),
    "Irak ": ("Iraq", "high", ""),

    # --- Afrique ---
    "Égypte": ("Egypt", "high", "Égypte = Egypt (gw 651)."),
    "Libye": ("Libya", "high", "Libye = Libya (gw 620)."),
    "Tunisie": None,  # actuel via protectorat
    "Algérie": None,  # actuel via protectorat
    "Maroc": None,  # actuel (historique+ISO traité à part)
    "Soudan": ("Sudan", "high", "Soudan = Sudan (gw 625)."),
    "Soudan du Sud": None,
    "Érythrée": ("Eritrea", "medium",
        "Érythrée 1943-1962 (fédération britanniques puis annexion éthiopienne) ; "
        "CShapes « Eritrea » (gw 531)."),
    "Somalie": ("Somalia", "high", "Somalie = Somalia (gw 521)."),
    "Somalie italienne": ("Italian Somaliland", "high",
        "Somalie italienne 1943-1960 = Italian Somaliland (gw 5200)."),
    "Somalie britannique": None, "British Somaliland": None,
    "Djibouti": None,
    "Éthiopie": ("Ethiopia", "high", "Éthiopie = Ethiopia (gw 530)."),
    "Kenya": ("Kenya", "high", "Kenya = Kenya (gw 501), 1962-1963."),
    "Kenya, Ouganda": (None, "low",
        "Groupement colonial COG (1956-1962) ; pas d'entité CShapes unique → none."),
    "Ouganda": None,
    "Tanzanie": None,
    "Tanganyika": ("Tanzania (Tanganyika)", "high",
        "Tanganyika = Tanzania (Tanganyika) (gw 510)."),
    "Zanzibar": ("Zanzibar", "high", "Zanzibar = Zanzibar (gw 511), 1963-1964."),
    "Ouganda ": ("Uganda", "high", ""),
    "Rwanda": None, "Burundi": ("Burundi", "high", "Burundi = Burundi (gw 516)."),
    "Ruanda-Urundi": ("Rwanda-Urundi", "high",
        "Ruanda-Urundi = Rwanda-Urundi (gw 515), tutelle belge 1960-1962."),
    "Centrafrique": ("Central African Republic", "high",
        "Centrafrique = Central African Republic (gw 482)."),
    "Tchad": None,
    "Cameroun": None,
    "Cameroun britannique": ("British Cameroons", "high",
        "Cameroun britannique 1957-1961 = British Cameroons (gw 472)."),
    "Cameroun et Togo britanniques": (None, "low",
        "Groupement colonial COG (1943-1957) ; British Cameroons + British "
        "Togoland — pas d'entité unique → none."),
    "Nigeria": None, "Ghana": None,
    "Gold Coast": None,
    "Gambie": ("Gambia", "high", "Gambie = Gambia (gw 420), 1961-1965."),
    "Sénégal": None, "Mali": None,
    "Mauritanie": None, "Niger": None, "Bénin": None,
    "Dahomey": ("Benin", "high",
        "Dahomey 1960-1975 = BÉNIN actuel (renommé en 1975) ; CShapes « Benin » "
        "(gw 434) span 31.07.1960→30.12.2023 couvre la période ; même territoire, "
        "seul le nom change en 1975."),
    "Burkina Faso": None, "Haute-Volta": ("Burkina Faso (Upper Volta)", "high",
        "Haute-Volta = Burkina Faso (Upper Volta) (gw 439), 1960-1984."),
    "Côte d’Ivoire": None,
    "Guinée": None, "Guinée équatoriale": None,
    "Gabon": None, "Cong": None,
    "Congo belge": ("Congo, Democratic Republic of (Zaire)", "medium",
        "Congo belge 1943-1960 = Congo léopoldien ; CShapes « Congo, Democratic "
        "Republic of (Zaire) » (gw 490) span colonial. Homonymie Congo (Brazzaville) "
        "à arbitrer."),
    "Congo": ("Congo", "low",
        "Congo 1960-1992 : ambiguïté Congo-Brazzaville vs Zaïre. CShapes « Congo » "
        "(gw 484) = Brazzaville. Le COG a aussi « République du Congo », « Zaïre », "
        "« République démocratique du Congo » → arbitrer la cohérence."),
    "République du Congo": ("Congo", "low",
        "République du Congo 1960-1965 = Congo-Brazzaville ; CShapes « Congo » "
        "(gw 484). Chevauche « Congo » COG — arbitrer."),
    "République démocratique du Congo": ("Congo, Democratic Republic of (Zaire)", "low",
        "RDC 1965-1971 = Congo-Léopoldville/Zaïre ; CShapes gw 490."),
    "Zaïre": ("Congo, Democratic Republic of (Zaire)", "high",
        "Zaïre 1971-1997 = Congo, Democratic Republic of (Zaire) (gw 490)."),
    "Angola": ("Angola", "high", "Angola = Angola (gw 540), 1975-1992."),
    "Zambie": None, "Zimbabwe": None,
    "Rhodésie du Sud": ("Zimbabwe (Rhodesia)", "medium",
        "Rhodésie du Sud 1968-1980 ; CShapes « Zimbabwe (Rhodesia) » (gw 552). "
        "Homonymie Rhodésie/Zimbabwe → arbitrer."),
    "Rhodésie du Nord": None,
    "Fédération du Rhodesia et Nyassaland": None,
    "Malawi": None, "Mozambique": ("Mozambique", "high", "Mozambique = Mozambique (gw 541)."),
    "Namibie": ("Namibia", "medium",
        "Namibie 1968-1990 (Sud-Ouest africain sous administration sud-africaine) ; "
        "CShapes « Namibia » (gw 565). Le COG a aussi « Sud-Ouest africain » → "
        "arbitrer."),
    "Sud-Ouest africain": ("Namibia", "medium",
        "Sud-Ouest africain 1943-1968 = NAMIBIE actuelle (indépendance 1990) ; "
        "CShapes « Namibia » (gw 565) span 16.12.1920→25.10.1966 couvre la "
        "période (intersection temporelle maximale). Même territoire sous "
        "administration sud-africaine ; le COG le distingue de « Namibie » "
        "1968-1990 (même contour, span 26.10.1966→19.03.1990)."),
    "Union sud-africaine": ("South Africa", "medium",
        "Union sud-africaine 1943-1966 = South Africa (gw 560)."),
    "Union de l'Afrique du Sud": None,
    "Botswana": None, "Lesotho": None, "Swaziland": None, "Eswatini": None,
    "Madagascar": None,  # actuel 99333 (depuis 1960) — historique hors périmètre
    "Maurice": None, "Seychelles": None,
    "Comores": ("Comoros", "high", "Comores = Comoros (gw 581), 1975-2001."),
    "Île de la Réunion": None, "Réunion": None,
    "Guinée espagnole et îles Canaries": (None, "low",
        "Groupement colonial COG ; Guinée espagnole (Río Muni) + Canaries — pas "
        "d'entité CShapes unique → none."),
    "Territoires espagnols en Afrique du Nord": (None, "low",
        "Groupement colonial espagnol (Ifni, Plazas de soberanía…) ; pas d'entité "
        "CShapes unique → none."),
    "Territoire espagnol de Guinée": None,

    # --- Amériques ---
    "Canada": ("Canada", "high", "Canada = Canada (gw 20), 1943-1949."),
    "Terre-Neuve": ("Newfoundland", "high",
        "Terre-Neuve = Newfoundland (gw 21), domaine avant 1949 (annexion Canada)."),
    "Labrador": (None, "low",
        "Labrador 1943-1949 ; pas d'entité CShapes distincte (part du Canada / "
        "Terre-Neuve) → none."),
    "Îles Hawaï": ("Hawaii", "high", "Îles Hawaï = Hawaii (gw 304), territoire 1943-1959."),
    "États-Unis ": ("United States of America", "high", ""),
    "Territoires des États-Unis en Amérique": (None, "low",
        "Groupement COG (zone du Panama, Caraïbes…) ; pas d'entité CShapes unique "
        "→ none."),
    "Territoires des États-Unis en Océanie": (None, "low",
        "Groupement COG (Guam, Samoa américaines…) ; pas d'entité CShapes unique "
        "→ none."),
    "Îles Philippines et Guam": (None, "low",
        "Groupement COG 1943-1946 (Philippines + Guam) ; pas d'entité unique → none."),
    "Mexique": None, "Brésil": None, "Argentine": None, "Chili": None,
    "Pérou": None, "Colombie": None, "Venezuela": None, "Équateur": None,
    "Bolivie": ("Bolivia", "high", "Bolivie = Bolivia (gw 145)."),
    "Paraguay": None, "Uruguay": None,
    "Cuba": None, "Haïti": None, "République dominicaine": None,
    "Jamaïque": None,
    "Jamaïque, Bermudes, Trinité-et-Tobago": (None, "low",
        "Groupement colonial COG (West Indies) ; pas d'entité CShapes unique → none."),
    "Trinité-et-Tobago": None, "Bahamas": None, "Barbade": None,
    "Guatemala": None, "Honduras": None, "Salvador": None,
    "Nicaragua": None, "Costa Rica": None, "Panama": None,
    "Guyane britannique": ("Guyana", "medium",
        "Guyane britannique 1943-1966 = British Guiana ; CShapes « Guyana » "
        "(gw 110)."),
    "Surinam": None, "Guyane": None,

    # --- Océanie ---
    "Australie": None, "Nouvelle-Zélande": None,
    "Papouasie-Nouvelle-Guinée": ("Papua New Guinea", "high",
        "Papouasie-Nouvelle-Guinée = Papua New Guinea (gw 910), 1975-."),
    "Nouvelle-Guinée néerlandaise": ("West Irian (Dutch New Guinea)", "high",
        "Nouvelle-Guinée néerlandaise = West Irian (Dutch New Guinea) (gw 851)."),
    "Nouvelle-Guinée": None,
    "Îles Salomon": None, "Fidji": ("Fiji", "high", "Fidji = Fiji (gw 950)."),
    "Vanuatu": None, "Nouvelle-Calédonie": None,
    "Polynésie française": None,
    "Samoa occidentales": (None, "low",
        "Samoa occidentales (Samoa allemande) 1962-1997 — attention, le COG date "
        "1962-1997 alors que l'indépendance allemande est antérieure ; CShapes n'a "
        "pas « Samoa » → none."),
    "Terres australes antarctiques": None,

    # --- Groupements coloniaux britanniques (Territoires britanniques en …) ---
    "Bornéo britannique": (None, "low",
        "Bornéo britannique 1943-1963 (crown colony) ; CShapes a Sabah/Sarawak "
        "distincts, pas de « British Borneo » → none (ou union à curer)."),
    "États malais fédérés": ("Federated Malay States", "high",
        "États malais fédérés = Federated Malay States (gw 821)."),
    "États malais non fédérés": ("Unfederated Malay States", "high",
        "États malais non fédérés = Unfederated Malay States (gw 822)."),
    "Établissements des détroits": ("Straits Settlements", "high",
        "Établissements des détroits = Straits Settlements (gw 826 ?)."),
    "Brunei": ("Brunei", "high", "Brunei = Brunei (gw 835)."),
    "Honduras britannique": ("Belize", "medium",
        "Honduras britannique 1943-1981 = Belize (British Honduras) (gw 80)."),
    "Territoires britanniques au Proche-Orient": (None, "low",
        "Groupement COG (Transjordanie, Palestine, Aden…) ; pas d'entité unique → none."),
    "Territoires britanniques dans les Antilles et Bermudes": (None, "low",
        "Groupement COG ; pas d'entité unique → none."),
    "Territoires britanniques de l’océan Indien": (None, "low",
        "Groupement COG (Maurice, Seychelles, BIOT…) ; pas d'entité unique → none."),
    "Territoires britanniques en Afrique australe": (None, "low",
        "Groupement COG ; pas d'entité unique → none."),
    "Territoires britanniques en Afrique occidentale": (None, "low",
        "Groupement COG ; pas d'entité unique → none."),
    "Territoires britanniques en Méditerranée": (None, "low",
        "Groupement COG (Malte, Chypre, Gibraltar…) ; pas d'entité unique → none."),
    "Territoires britanniques en Océanie": (None, "low",
        "Groupement COG ; pas d'entité unique → none."),
    "Territoires britanniques dans l’océan Atlantique Sud": (None, "low",
        "Groupement COG (Sainte-Hélène…) ; pas d'entité unique → none."),
    "Territoires de la Nouvelle-Zélande": (None, "low",
        "Groupement COG ; pas d'entité unique → none."),
    "Territoires de l’Australie en Océanie": (None, "low",
        "Groupement COG ; pas d'entité unique → none."),
    "Territoires australiens de l’océan Indien": (None, "low",
        "Groupement COG (territoire australien des océans Indien) ; pas d'entité "
        "unique → none."),
    "Territoires néerlandais en Amérique": (None, "low",
        "Groupement COG (Antilles néerlandaises, Surinam…) ; pas d'entité unique → none."),
    "Territoires portugais de l’océan Atlantique": (None, "low",
        "Groupement COG (Cap-Vert, Guinée-Bissau, Sao Tomé…) ; pas d'entité unique "
        "→ none."),
    "Territoires portugais en Asie": (None, "low",
        "Groupement COG (Goa, Timor, Macao…) ; pas d'entité unique → none."),
    "Indes orientales néerlandaises": None,
    "Surinam néerlandais": None,
    "Antilles néerlandaises": None,
    "Macao": (None, "low",
        "Macao 1975-1999 (territoire britannique COG ? non — portugais) ; CShapes "
        "n'a pas Macao → none."),
    "Hong Kong": (None, "low",
        "Hong Kong 1943-1997 (colonie britannique) ; CShapes n'a pas Hong Kong "
        "distinct → none."),
    "Tanger": (None, "low",
        "Tanger 1943-1956 = zone internationale de Tanger ; pas d'entité CShapes "
        "→ none."),
    "Fédération d’Arabie du Sud": ("Federation of South Arabia", "high",
        "Fédération d'Arabie du Sud = Federation of South Arabia (gw 690), "
        "1962-1967. Correspondance exacte."),
    "Protectorat d’Arabie du Sud": ("Federation of South Arabia", "low",
        "Protectorat d'Arabie du Sud 1962-1967 ; CShapes « Federation of South "
        "Arabia » couvre la période mais le COG distingue protectorat/fédération → "
        "arbitrer."),
    "Aden": None,
    "Fédération du Sud de l'Arabie": None,
    "États du Golfe": None,
    "Trinité": None,
    "Bermudes": None,
    "Îles Caïmans": None,
    "Fédération du Mali": ("Mali", "medium",
        "Fédération du Mali 1960 (Mali + Sénégal bref) ; CShapes « Mali » (gw 432) "
        "span 19.06.1960→20.09.1960 correspond à la fédération. Arbitrer."),
    "Fédération d'Afrique orientale": None,
    "Afrique orientale anglaise": None,
    "Afrique orientale française": None,
    "Cote française des Somalis": None,
    "Établissements français de l’Inde": None,  # déjà en chaîne (former-colonies)
    "Nouvelles-Hébrides": None,  # actuel via former-colonies

    # --- Compléments diagnostic phase 0 : 9 libellés historiques manquants ---
    "Chypre": ("Cyprus", "high",
        "Chypre 1960-1994 (indépendance 1960) ; CShapes « Cyprus » (gw 352), "
        "span 15.08.1960→30.12.2023, couvre la période."),
    "Maldives": ("Maldives", "high",
        "Maldives 1958-1965 ; CShapes « Maldives » (gw 781), span "
        "15.12.1887→24.05.1965. ND : code COG 99229 partagé avec « Îles "
        "britanniques de l’Océan Indien » (particularité COG)."),
    "Malte": ("Malta", "high",
        "Malte 1964-1974 (indépendance 1964) ; CShapes « Malta » (gw 338), "
        "span 20.09.1964→30.12.2023. Décalage d’un jour à l’ouverture (COG "
        "21.09, CShapes 20.09) — négligeable."),
    "République arabe unie": (None, "low",
        "1958-1961 : République arabe unie (Égypte + Syrie) ; CShapes ne "
        "modélise pas l’union (Égypte et Syrie distinctes). 2e période COG "
        "1961-1971 anachronique (UER dissoute 09-1961), probablement ≈ Égypte. "
        "Pas de source propre → none + needs_review."),
    "République tchèque": ("Czech Republic", "high",
        "République tchèque 1993-2019 (divorce de Velours) ; CShapes « Czech "
        "Republic » (gw 316), span 31.12.1992→30.12.2023, couvre la période."),
    "Turquie": ("Turkey (Ottoman Empire)", "high",
        "Turquie 1943-1966 ; CShapes « Turkey (Ottoman Empire) » (gw 640) "
        "poursuit l’entité depuis la république (span 13.10.1923→30.12.2023) "
        "— couvre la période ; géométrie = Turquie républicaine."),
    "URSS": ("Russia (Soviet Union)", "high",
        "URSS 1943-1991 (15 périodes COG, dont dissolution 1991) ; CShapes « "
        "Russia (Soviet Union) » (gw 365, 24 spans dont la dissolution). Span "
        "choisi par intersection temporelle maximale (build_spec)."),
    "Vatican": (None, "low",
        "Vatican 1943-2019 (microÉtat 0,44 km²) ; CShapes ne le modélise pas. "
        "Pas de source propre → none + needs_review (curable via Natural Earth "
        "ou polygone curé)."),
    "Îles britanniques de l’Océan Indien": (None, "low",
        "BIOT 1943-1958 (3 périodes COG, code 99229 partagé avec Maldives) ; "
        "CShapes n’a pas d’entité dédiée (BIOT créée en 1965). Pas de source "
        "propre → none + needs_review."),
}

# ---------------------------------------------------------------------------
# Libellés ACTUELS sans ISO (14) → source curée ou CShapes ou none
# Format : label -> (builder, source, confiance, note)
# builder ∈ {cshapes_span, curated_polygon, none}
# ---------------------------------------------------------------------------
CURRENT_NOISO_MAP = {
    "Kosovo": ("cshapes_span", "Kosovo", "high",
        "Kosovo (indépendance 2008) ; CShapes « Kosovo » (gw 306?). Pas de code "
        "ISO 3166-1 officiel → CShapes."),
    "Île des Faisans": ("curated_polygon", "chain_981", "high",
        "Île des Faisans — réutilisation du contour OSM validé en chaîne (981, "
        "source osm) ; point litigieux France/Espagne sur la Bidassoa."),
    "Dépendances de la Couronne britannique": (None, None, "low",
        "Dépendances de la Couronne (Man, îles Channel) ; pas de contour unique "
        "CShapes/geoBoundaries → none + needs_review."),
    "Territoires norvégiens en Atlantique Nord": (None, None, "low",
        "Bouvet, Peter Ier Oscar… ; pas de source propre → none."),
    "Terres australes norvégiennes": (None, None, "low",
        "Bouvet, Peter Ier… ; pas de source propre → none."),
    "Territoires australiens de l’océan Indien": (None, None, "low",
        "Territoire australien des océans Indien (Cocos, Christmas) ; Christmas "
        "a un ISO (CXR) mais le regroupement non → none."),
    "Territoires britanniques dans les Antilles et Bermudes": (None, None, "low",
        "Groupement → none."),
    "Territoires britanniques dans l’océan Atlantique Sud": (None, None, "low",
        "Groupement (Sainte-Hélène, Ascension, Tristan) → none."),
    "Territoires des États-Unis en Amérique": (None, None, "low",
        "Groupement → none."),
    "Territoires des États-Unis en Océanie": (None, None, "low",
        "Groupement (Guam…) → none."),
    "Territoires de la Nouvelle-Zélande": (None, None, "low",
        "Groupement (Cook, Niue…) → none."),
    "Territoires de l’Australie en Océanie": (None, None, "low",
        "Groupement → none."),
    "Territoire antarctique argentin": (None, None, "low",
        "Territoire antarctique argentin (revendication) ; Natural Earth a les "
        "revendications antarctiques mais pas via geoBoundaries/CShapes → none "
        "(ou Natural Earth à curer)."),
    "Territoire antarctique chilien": (None, None, "low",
        "Territoire antarctique chilien (revendication) → none."),
}

# ---------------------------------------------------------------------------
# Libellés HISTORIQUES avec ISO (3) → CShapes (géométrie historique, pas
# geoBoundaries actuel)
# Format : (code, start, end) -> (cshapes_name, confiance, note)
# ---------------------------------------------------------------------------
HISTORICAL_ISO_MAP = {
    ("99343", "1956-01-01", "2011-07-09"): ("Sudan", "high",
        "Soudan 1956-2011 (avant le Sud-Soudan) ; CShapes « Sudan » (gw 625) "
        "span 31.12.1955→07.07.2011. ISO3 SDN présent mais géométrie historique."),
    ("99350", "1956-03-02", "1956-10-29"): ("Morocco", "medium",
        "Maroc 1956-03→1956-10 (indépendance brève avant protectorat espagnol "
        "ré tabli ?) ; CShapes « Morocco » (gw 600) span 01.03.1956→05.04.1956 / "
        "06.04.1956→08.04.1958. Période courte, arbitrer."),
    ("99121", "2006-06-08", "2007-02-08"): ("Serbia", "medium",
        "Serbie 2006-06→2007-02 (Serbie-et-Monténégro résiduel après "
        "indépendance du Monténégro) ; CShapes « Serbia » (gw 340) span "
        "05.06.2006→15.02.2008. ISO3 SRB."),
}