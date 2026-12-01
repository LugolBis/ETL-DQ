#import "@preview/typslides:1.3.3": *
#import "@preview/diagraph:0.3.0": raw-render
#import "@preview/algo:0.3.6": algo, comment, d, i

#show: typslides.with(
  ratio: "16-9",
  theme: "purply",
  font: "Fira Sans",
  font-size: 20pt,
  link-style: "color",
)

#let dq-green = rgb("#2e7d32")
#let dq-red = rgb("#c62828")
#let dq-accent = rgb(99, 0, 60)
#let dq-ok = text(fill: dq-green, weight: "bold")[✓ valide]
#let dq-ko = text(fill: dq-red, weight: "bold")[✗ invalide]

#let dq-slide(title, outlined: false, size: 18pt, body) = slide(title: title, outlined: outlined)[
  #set text(size: size)
  #show math.equation.where(block: true): set block(above: 0.55em, below: 0.55em)
  #body
]

#let dq-box(body, title: "Paramètres fixés :") = block(
  width: 100%,
  inset: 8pt,
  radius: 4pt,
  fill: luma(245),
  stroke: (left: 3pt + dq-accent),
  [#text(size: 16pt)[#strong(title) #body]],
)

#let dq-note(body) = text(size: 14pt, fill: luma(80), body)

#let dq-score(body) = align(center, block(inset: 10pt, radius: 4pt, stroke: 0.6pt + luma(150), body))

#let dq-table(header, rows, cols: none, size: 15pt, tint: true) = {
  set text(size: size)
  table(
    columns: if cols == none { header.map(_ => 1fr) } else { cols },
    inset: 5pt,
    stroke: 0.5pt + luma(170),
    align: left + horizon,
    fill: (x, y) => if y == 0 { luma(232) } else if not tint { none } else if rows.at(y - 1).at(0) {
      rgb("#e8f5e9")
    } else { rgb("#ffebee") },
    ..header.map(h => strong(h)),
    ..rows.map(r => r.slice(1)).flatten(),
  )
}

#let dq-node(title, body) = block(
  width: 100%,
  inset: 6pt,
  radius: 3pt,
  stroke: 0.6pt + luma(120),
  fill: luma(248),
  [#strong(title) \ #text(size: 12pt, body)],
)
#let dq-flow(body) = block(inset: 8pt, radius: 4pt, stroke: 0.8pt + dq-accent, fill: luma(248), body)

// Title page
#front-slide(
  title: "Qualité de Données d'un Système de médiation",
  subtitle: [Projet de Qualité de Données - M2 DataScale],
  authors: [
    #grid(
      columns: (1fr, 0.9fr),
      gutter: 1em,
      align: (left + horizon, right + horizon),
      [
        Loïc Desmarès\
        Ahmad Hatoum\
        Cyrus Noukpozounkou\
        Mohamed Anis Yaici\
        #v(0.3em)
        #link("https://github.com/LugolBis/ETL-DQ")
      ],
      [
        #image("../img/logoups.svg", height: 30%)
      ],
    )
  ],
  info: [

  ],
)

#table-of-contents(title: "Sommaire")

#title-slide[Introduction]

//  Introduction
#slide(title: "Introduction")[
  Nous nous intéressons ici aux enjeux suivants des *Systèmes de médiation* :
  - Évaluation de la Qualité de données
  - Intégration d'une solution de *BI* pour analyser les métriques
  - Amélioration de la Qualité de données

  Contexte technique :
  - *ETL* : Airflow (DAG `data_quality_assessment`)
  - BI : Dashboards *Superset*
  - *4 sources* intégrées vers 3 relations cibles
  - *9 métriques* consolidées, réparties en *5 facettes* de qualité
]

#slide(title: "Introduction - Système de médiation")[
  #align(center)[#image("../img/ms_gs.png")]
]

#slide(title: "Introduction - Pipeline Airflow")[
  #align(center + horizon, image("../img/pipeline.png", width: 100%))
]

#slide(title: "Introduction - Notations communes")[
  Quelques notations :

  - $R$ : relation, $N = |R|$ son nombre de n-uplets.
  - $C$ : attributs de $R$ ; $C' subset.eq C$ : attributs évalués.
  - $t[c]$ : valeur de l'attribut $c$ du n-uplet $t in R$.
  - $bb(1)[dot]$ : fonction indicatrice (1 si vrai, 0 sinon).
  - $phi in [0, 1]$ : score de qualité de données, *1 = aucune anomalie*.
  - Un score par règle, au plus fin niveau (métrique, source, règle).
]


// DQ - Conformité
#title-slide[Conformité]

#dq-slide("Conformité - Format des chaînes", size: 17pt)[
  *Concept* : évaluer par expression régulière le format des chaînes de caractères.

  Soit $P$ un ensemble de patterns des formats attendus pour le sous ensemble de colonnes $C'$ :
  $ phi_p (c, R) = 1/N sum_(t in R) bb(1)["match"(t[c], p)] $

  $ forall p in P : quad {phi_p (c, R)}_(c in C') $


  Le plus fin niveau de granularité est donc (colonne, pattern).

  #dq-box[
    $R$ = `Source1.Population`, #h(1em) $C' = {"Adresse"}$, #h(1em) $P = {p}$ avec $p$ = `^\d{1,3} .+, \d{5}$`
  ]

  #dq-table(
    ("ID_Personne", "Adresse", [$"match"(t["Adresse"], p)$], "Verdict"),
    (
      (true, [1], [`12 rue de Rivoli, 75004`], [1], dq-ok),
      (false, [2], [`12`], [0], dq-ko),
    ),
    cols: (auto, 1fr, auto, auto),
  )

  #dq-score[$phi_p ("Adresse", R) = 1/2 = 0.5$]
]

#dq-slide("Conformité - Ensemble fini de labels", size: 17pt)[
  *Concept* : l'ensemble des valeurs d'un attribut appartient à un ensemble prédéfini de labels $L$.

  $ phi_L (c, R) = 1/N sum_(t in R) bb(1)[t[c] in L] $

  $ forall L : quad {phi_L (c, R)}_(c in C') $

  Le plus fin niveau de granularité est donc (colonne, ensemble).

  #dq-box[
    $R$ = `Source3.CSP`, #h(1em) $C' = {"ID_CSP"}$ \
    #text(
      size: 14pt,
    )[$L$ = {_agriculteurs exploitants_ ; _artisans, commerçants et chefs d'entreprise_ ; _cadres et professions intellectuelles supérieures_ ; _professions intermédiaires_ ; _employés_ ; _ouvriers_ ; _retraités_ ; _autres personnes sans activité professionnelle_}]
  ]

  #dq-table(
    ("ID_CSP", [$t["ID_CSP"] in L$], "Verdict"),
    (
      (true, [`ouvriers`], [1], dq-ok),
      (false, [`ouvrier qualifié`], [0], dq-ko),
    ),
    cols: (1fr, auto, auto),
  )

  #dq-score[$phi_L ("ID_CSP", R) = 1/2 = 0.5$]
]

#dq-slide("Conformité - Validité d'intervalles")[
  *Concept* : comparer les inégalités d'une relation ternaire.

  Pour tout $t$ de `Source3.CSP` :
  $t$[`Salaire_Min`] $<=$ $t$[`Salaire_Moyen`] $<=$ $t$[`Salaire_Max`].

  Soit $(x, y, z) in C^3$ avec $x != y != z$ :

  $ phi_("VI")(x, y, z) = 1 - 1/N sum_(t in R) bb(1)[not (t[x] <= t[y] <= t[z])] $

  #dq-box[
    $R$ = `Source3.CSP`, #h(1em) $(x, y, z) = ("Salaire_Min", "Salaire_Moyen", "Salaire_Max")$
  ]

  #dq-table(
    ("ID_CSP", "Salaire_Min", "Salaire_Moyen", "Salaire_Max", [$x <= y <= z$], "Verdict"),
    (
      (true, [`employés`], [1400], [1800], [2400], [oui], dq-ok),
      (false, [`ouvriers`], [1900], [1600], [2200], [non : $x > y$], dq-ko),
    ),
    cols: (1fr, auto, auto, auto, auto, auto),
  )

  #dq-score[$phi_("VI")(x, y, z) = 1 - 1/2 = 0.5$]
]

#dq-slide("Conformité - Clés étrangères (extra-sources)", size: 15pt)[
  On définit les fonctions suivantes :
  - Extraction $"Exp"(R_1, C_1, theta)$ : produit les colonnes $K = C_2$ en appliquant la suite d'opérations $theta$ à $C_1$.
  - Jointure approximative : $"Fuzzy"(R_1, R_2, C_1, C_2) = {t_1 in R_1 : exists t_2 in R_2, t_2[C_2] gt.closed.eq t_1[C_1]}$

  $ phi^"fk" = 1/N_1 abs({t_1 in R_1 : exists t_2 in R_2, t_1[C_1] = t_2[C_2]}) $
  $ phi^"fk"_"exp" = 1/N_1 abs({t_1 in "Exp"(R_1, C_1, theta) : exists t_2 in R_2, t_1[C_2] = t_2[C_2]}) $
  $ phi^"fk"_"fuz" = 1/N_1 abs("Fuzzy"(R_1, R_2, C_1, C_2)) $

  $
    phi_"fk" (R_1, R_2, cal(C)) = union.big_(cal(C)_"fk") {phi^"fk"} union union.big_(cal(C)_"exp") {phi^"fk"_"exp"} union union.big_(cal(C)_"fuz") {phi^"fk"_"fuz"}
  $

  Avec $cal(C)_"fk" subset.eq C_1 times C_2, cal(C)_"fuz" subset.eq C_1 times C_2$ et $cal(C)_"exp" subset.eq C_1 times C_2 times Theta$
]

#dq-slide("Conformité - Clés étrangères exemples")[
  #dq-table(
    ("Variante", "Paramètres", "Donnée valide", "Donnée invalide"),
    (
      (
        true,
        [$phi^"fk"$],
        [$R_1.C_1$ = `Source2.Consommation.Code_Postal` \ $R_2.C_2$ = `Source4.IRIS.ID_Ville`],
        [#dq-ok \ `91000` $in$ `ID_Ville`],
        [#dq-ko \ `91300` $in.not$ `ID_Ville`],
      ),
      (
        true,
        [$phi^"fk"_"exp"$],
        [$R_1.C_1$ = `Source1.Consommation.Code_Postal` \ $R_2.C_2$ = `Source4.IRIS.ID_Ville`, $theta$ = `map_as_city`],
        [#dq-ok \ `75011` $->$ `Paris` $in$ `ID_Ville`],
        [#dq-ko \ `69003` $->$ `69003` $in.not$ `ID_Ville`],
      ),
      (
        true,
        [$phi^"fk"_"fuz"$],
        [$R_1.C_1$ = `Source1.Population.CSP` \ $R_2.C_2$ = `Source3.CSP.Desc`],
        [#dq-ok \ `cadres` contenu dans `cadres et professions…`],
        [#dq-ko \ `plombier` contenu dans aucune `Desc`],
      ),
    ),
    cols: (auto, 1.5fr, 1fr, 1fr),
    size: 18pt,
    tint: false,
  )
]


// DQ : Hétérogénéité
#title-slide[Hétérogénéité]

#dq-slide("Hétérogénéité - Dispersion relative (inter-sources)")[
  *Concept* : comparer le coefficient de variation de deux colonnes de sources différentes.

  $
    "CV"(X) = sigma_X / abs(mu_X), quad "d"_"CV" (X, Y) = ln("CV"(X) / "CV"(Y)), quad "attendu : " abs("d"_"CV") <= ln 5
  $

  $
    phi_("d"_"CV") (R_1, R_2) = {bb(1)[abs("d"_"CV" (pi_(c_1) (R_1), pi_(c_2) (R_2))) <= ln 5]}_((c_1, c_2) in C'_1 times C'_2)
  $

  #dq-box[
    $R_1$ = `Source1.Consommation`, $R_2$ = `Source2.Consommation`, $(c_1, c_2) = ("NB_KW_Jour", "NB_KW_Jour")$ seuil $ln 5 approx 1.61$, #h(1em) $X = {10, 12, 11, 9, 13}$ (`Source1`), #h(1em) $"CV"(X) approx 0.129$
  ]

  #dq-table(
    ([$Y$ (`Source2`)], [$"CV"(Y)$], [$"d"_"CV" (X, Y)$], "Verdict"),
    (
      (true, [$\{9, 14, 11, 12, 10\}$], [0.154], [$-0.18$], [#dq-ok : $abs("d"_"CV") <= ln 5$]),
      (
        false,
        [$\{11, 9, 12000, 10, 13000\}$ _(kWh et Wh mélangés)_],
        [1.224],
        [$-2.25$],
        [#dq-ko : $abs("d"_"CV") > ln 5$],
      ),
    ),
    cols: (1.6fr, auto, auto, auto),
  )

  #dq-score[$phi_("d"_"CV") = {1}$ (cas valide) #h(2em) $phi_("d"_"CV") = {0}$ (cas invalide)]
]

#dq-slide("Hétérogénéité - Ratio de position (intra-source)")[
  *Concept* : mesurer si $y$ est proche des extremums $x$ et $z$, avec $forall t in R, t[x] <= t[y] <= t[z]$.

  $ "RP"(R, x, y, z, epsilon) = 1/N sum_(t in R) bb(1)[(t[y] - t[x]) / (t[z] - t[x]) in.not [epsilon, 1 - epsilon]] $

  $ phi_"RP" (R) = {1 - "RP"(R, x, y, z, epsilon)}_((x, y, z) in C_x times C_y times C_z), quad epsilon in [0, 1] $

  #dq-box[
    $R$ = `Source3.CSP`, #h(1em) $(x, y, z) = ("Salaire_Min", "Salaire_Moyen", "Salaire_Max")$, #h(1em) $epsilon = 0.1$, soit $[epsilon, 1 - epsilon] = [0.1, 0.9]$
  ]

  #dq-table(
    ("ID_CSP", "Min", "Moyen", "Max", [$(y - x) / (z - x)$], "Verdict"),
    (
      (true, [`employés`], [1400], [1800], [2400], [$400 / 1000 = 0.40$], dq-ok),
      (false, [`ouvriers`], [1500], [2380], [2400], [$880 / 900 approx 0.98$], dq-ko),
    ),
    cols: (1fr, auto, auto, auto, auto, auto),
  )

  #dq-score[$phi_"RP" (R) = 1 - 1/2 = 0.5$]
]


// DQ : Complétude
#title-slide[Complétude]

#dq-slide("Complétude - Valeurs non nulles")[
  *Concept* : pourcentage de valeurs renseignées pour chaque attribut évalué.

  $ phi_"compl" (R) = {1/N sum_(t in R) bb(1)[t[c] != "null"]}_(c in C') $

  #dq-box[
    $R$ = `Source1.Consommation`, #h(1em) $C' = {"NB_KW_Jour"}$
  ]

  #dq-table(
    ("ID_Adr", "Nom_Rue", "NB_KW_Jour", [$t[c] != "null"$], "Verdict"),
    (
      (true, [`A-0412`], [`rue de Rivoli`], [14.2], [1], dq-ok),
      (false, [`A-0413`], [`rue Monge`], [`NULL`], [0], dq-ko),
    ),
    cols: (auto, 1fr, auto, auto, auto),
  )

  #dq-score[$phi_"compl" = {"NB_KW_Jour" : 1/2 = 0.5}$]
]


//  DQ : Unicité
#title-slide[Unicité]

#dq-slide("Unicité - Doublons intra-source")[
  *Concept* : détecter les doublons partiels sur un sous-ensemble d'attributs $C'$.

  $ "freq"(R, C_k, v) = abs({t in R : pi_(C_k)(t) = v}) $

  $ phi_"uniq" (R, C) = {1/N sum_(t in R) bb(1)["freq"(R, C', pi_(C')(t)) = 1]}_(C' subset.eq C) $

  #dq-box[
    $R$ = `Source1.Consommation`, #h(1em) $C' = ("N", "Nom_Rue", "Code_Postal")$
  ]

  #dq-table(
    ("N", "Nom_Rue", "Code_Postal", "NB_KW_Jour", [$"freq"$], "Verdict"),
    (
      (true, [12], [`rue de Rivoli`], [75004], [14.2], [1], dq-ok),
      (false, [8], [`rue Monge`], [75005], [9.5], [2], dq-ko),
      (false, [8], [`rue Monge`], [75005], [21.7], [2], dq-ko),
    ),
    cols: (auto, 1fr, auto, auto, auto, auto),
  )

  #dq-score[$phi_"uniq" (R, C') = 1/3 approx 0.33$]
]

#dq-slide("Unicité - Doublons extra-sources")[
  *Concept* : détecter les doublons générés par l'union de deux sources.

  La formule est celle de l'unicité intra-source, appliquée à l'union :

  $ R_union = R_1 union R_2, quad C' = ("Nom", "Prénom") $

  $ phi_"uniq" (R_union, C') = 1/N sum_(t in R_union) bb(1)["freq"(R_union, C', pi_(C')(t)) = 1] $

  #dq-box[
    `Source1.Population` $union$ `Source2.Population`, #h(0.5em) $C' = ("Nom", "Prénom")$
  ]

  #dq-table(
    ("Source", "Nom", "Prénom", "Adresse", [$"freq"$], "Verdict"),
    (
      (true, [`S2`], [Durand], [Paul], [`12 rue du Pont, 91000`], [1], dq-ok),
      (false, [`S1`], [Martin], [Julie], [`5 rue Monge, 75005`], [2], dq-ko),
      (false, [`S2`], [Martin], [Julie], [`3 av. de la Liberté, 91000`], [2], dq-ko),
    ),
    cols: (auto, auto, auto, 1fr, auto, auto),
  )

  #dq-score[$phi_"uniq" (R_union, C') = 1/3 approx 0.33$]
]


// DQ - Cohérence
#title-slide[Cohérence]

#dq-slide("Cohérence - Distribution groupée des colonnes")[
  *Concept* : pour chaque couple de colonnes $(x, y)$, on étudie la distribution de $x$ groupée par $y$
  (groupes $g$ de taille $N_g$, moyenne $mu_g$, variance $V_g$ ; $mu$ et $V$ globales).

  $ V_"intra" = sum_g N_g / N V_g, quad M_1 = (V - V_"intra") / (V + epsilon) $

  $ M_2 = (max_g V_g) / (V_"intra" + epsilon), quad M_3 = (max_g sqrt(N_g) norm(mu_g - mu)) / (sqrt(V) + epsilon) $

  $
    R_"detected" = sigma_(M_1 > 1/2) (R_"agd"), quad phi_"coherence" (R) = abs(sigma_(M_2 <= 5 and M_3 <= 10) (R_"detected")) / abs(R_"detected")
  $

  \
  $R_"agd"$ = `AnalyzeGroupedDistribution(R)`. $M_1$ ($eta^2$) : lien entre $x$ et $y$. $M_2 > 5$ : règle globale qui ne tient pas dans un sous-groupe. $M_3 > 10$ : sous-groupe atypique (outliers).
]

#dq-slide("Cohérence - Distribution groupée des colonnes")[
  Afin de supporter des données multidimensionnelles on propose deux approches pour projeter les données textuelles sur un espace 2D (et ainsi pouvoir calculer des distances) :

  - On calcule une matrice de dissimilarité $D$ avec une distance d'Édition entre l'ensemble des valeurs textuelles d'un ensemble $X$, puis on utilise l'algorithme _t-SNE_ pour générer des embeddings à partir de $D$.

  - On utilise un _SLM_ (Small Language Model) pour générer les embeddings des données textuelles.
]

#let co-card(title, verdict, rows, metrics, score) = block(
  width: 100%,
  height: 8cm,
  inset: 10pt,
  radius: 4pt,
  stroke: 0.6pt + luma(160),
  [
    #text(size: 17pt)[*#title*] #h(1fr) #verdict
    #v(0.2em)
    #table(
      columns: (1fr, 1fr),
      inset: 5pt,
      align: center + horizon,
      stroke: (x, y) => (
        left: if x > 0 { 0.6pt + luma(170) },
        top: if y > 0 { 0.5pt + luma(215) },
      ),
      fill: (x, y) => if y == 0 { luma(232) } else if rows.at(y - 1).at(2) { rgb("#ffebee") },
      [*Code postal* ($y$)], [*`NB_KW_Jour`* ($x$)],
      ..rows.map(r => (raw(r.at(0)), if r.at(2) { text(fill: dq-red, weight: "bold", r.at(1)) } else { r.at(1) })).flatten(),
    )
    #v(1fr)
    #text(size: 14pt)[#metrics]
    #h(1fr)
    #text(size: 14pt)[#score]
  ],
)

#dq-slide("Cohérence - Distribution groupée des colonnes exemple", size: 16pt)[
  #dq-box[
    $R$ = `Source1.Consommation`, #h(1em) $(x, y) = ("NB_KW_Jour", "Code_Postal")$ \
    Seuils : $M_1 > 1/2$, #h(0.5em) $M_2 <= 5$, #h(0.5em) $M_3 <= 10$
  ]
  #v(0.3em)
  #grid(
    columns: (1fr, 1fr),
    column-gutter: 1em,
    align: top,
    co-card(
      [$D_1$],
      dq-ok,
      (("75004", [10, 11, 12], false), ("75005", [20, 21, 22], false), ("91000", [30, 31, 32], false)),
      [$M_1 = 0.99$, $M_2 = 1.00$, $M_3 = 2.11$],
      [$phi_"coherence" = 1$],
    ),
    co-card(
      [$D_2$],
      dq-ko,
      (
        ("75001", [10, 10], false),
        ("75002", [30, 30], false),
        ("75003", [50, 50], false),
        ("75004", [70, 70], false),
        ("75005", [90, 90], false),
        ("91000", [5, 95], true),
      ),
      [$M_1 = 0.66$, #text(fill: dq-red)[$M_2 = 6.00 > 5$], $M_3 = 1.79$],
      [$phi_"coherence" = 0$],
    ),
  )
  #v(1fr)
  $M_1 > 1/2$ dans les deux cas : la règle candidate $y -> x$ est détectée, mais seul $D_1$ la respecte dans chaque sous-groupe.
]

#title-slide[Analyses & BI]

#slide(title: "Analyses & BI - Facettes et métriques")[
  #set text(size: 18pt)
  #table(
    columns: (auto, 1fr, auto, auto, auto),
    inset: 10pt,
    stroke: 0.5pt + luma(170),
    align: left + horizon,
    fill: (x, y) => if y == 0 { luma(232) },
    [*Facette*], [*Métrique*], [*Source*], [*Règle*], [*Score*],
    table.cell(rowspan: 4)[Conformité], [Format des chaînes (regex)], [$R$], [$C'$], [$phi_p$],
    [Ensemble fini de labels], [$R$], [$C'$], [$phi_L$],
    [Validité d'intervalles], [$R$], [$c_1 <= c_2 <= c_3$], [$phi_"VI"$],
    [Clés étrangères (extra-sources)], [$R_1 -> R_2$], [$C'_1 -> C'_2$], [$phi_"fk"$],
    table.cell(rowspan: 2)[Hétérogénéité],
    [Dispersion relative (inter-sources)],
    [$R_1, R_2$],
    [$C'_1$],
    [$phi_("d"_"CV")$],
    [Ratio de position (intra-source)], [$R$], [$c_1, c_2, c_3$], [$phi_"RP"$],
    [Complétude], [Valeurs non nulles], [$R$], [$C'$], [$phi_"compl"$],
    [Unicité], [Doublons intra-source et extra-sources], [$R$], [$C'$], [$phi_"uniq"$],
    [Cohérence], [Distribution groupée des colonnes], [$R$], [$c_x, c_y$], [$phi_"coherence"$],
  )
]

#slide(title: "Analyses & BI - Stockage et agrégation des métriques")[
  *Méta-Modèle* : les métriques de qualité de données sont stockées par _Métrique_, _Règle_ et timestamp, permettant des analyses au plus fin niveau de granularité. On conserve les données historiques avec une stratégie *append-only*.

  *BI* : Les métriques sont normalisées au travers d'une vue et exposées aux Dashboards *Superset*. On applique une agrégation sur la dernière version $V^*$ (moyenne simple) :

  $ overline(phi)_G (g) = 1 / abs(V^*_g) sum_(t in V^*_g) t[phi] $

  On a 3 niveaux de granularité :\
  $("Métrique", "Source", "Règle") succ ("Métrique", "Source") succ ("Métrique")$.
]

#slide(title: "Analyses & BI - Méta-Modèle")[
  #align(center + horizon)[
    #image("../img/meta_modele.png", width: 100%)
    #dq-note[Version simplifiée : voir le méta-modèle complet dans le rapport.]
  ]
]

#slide(title: "Analyses & BI - Dashboard Superset")[
  #align(center)[#image("../img/dashboard.png")]
]

#title-slide[Amélioration de la Qualité de Données]

#dq-slide("Solutions d'amélioration par facette", size: 16pt)[
  #table(
    columns: (auto, auto, 1fr),
    inset: 7pt,
    stroke: 0.5pt + luma(170),
    align: left + horizon,
    fill: (x, y) => if y == 0 { luma(232) },
    [*Facette*], [*Métrique*], [*Solution*],
    table.cell(rowspan: 4)[Conformité],
    [Format],
    [Suite d'opérations $theta_p$ appliquée aux tuples fautifs],
    [Labels],
    [
      Label le plus proche mot à mot (Levenshtein, seuil $0.8$), sinon inchangé.\
      SLM envisageable sur des données plus variées.
    ],
    [Intervalles], [Permutation, sinon arrondi (seuil $s_a$), sinon `NULL`],
    [Clés étrangères], [Jointure par similarité $>= s_s$],
    table.cell(rowspan: 2)[Hétérogénéité],
    [Dispersion],
    [
      Régression Theil-Sen sur les quantiles, facteurs connus $cal("FC")$.\
      La présence d'un outlier impacte les quantiles et peut entraîner un $R^2$ négatif, illustrant à la fois la capacité de détection des anomalies et la limite de l'approche Theil-Sen, comme le montre la courbe d'évolution des scores.
    ],
    [RP], [Facteur $z in Z$ et opérateur $times$ ou $div$, vote au niveau du lot],
  )
]
#dq-slide("Solutions d'amélioration par facette", size: 16pt)[
  #table(
    columns: (auto, 1fr),
    inset: 7pt,
    stroke: 0.5pt + luma(170),
    align: left + horizon,
    fill: (x, y) => if y == 0 { luma(232) },
    [*Facette*], [*Solution*],
    [Complétude],
    [
      MICE (quantitatif), GAN (catégoriel)\
      Seul MICE a été utilisé en raison de l'absence de données catégorielles dont la complétude absolue est nécessaire.
    ],

    [Unicité],
    [Dépendances fonctionnelles approximatives (TANE), on utilise les données invalides identifiées par le processus d'évaluation de la qualité des données afin de réduire l'espace de recherche en élaguant les sous-arbres du treillis.\
      Un nœud $X = "LHS" union A$ n'est généré que s'il existe $K in C$ tel que $X subset.eq K$, avec $K$ l'ensemble des clés candidates invalides.],

    [Cohérence], [Filtrage des colonnes incohérentes],
  )
]

#dq-slide("Orchestration des améliorations")[
  #align(center)[
    #grid(
      columns: (auto, auto, auto, auto, auto, auto, auto),
      column-gutter: 0.5em,
      align: horizon + center,
      dq-flow[Conformité \ Hétérogénéité],
      [$arrow.r$],
      dq-flow[Unicité],
      [$arrow.r$],
      dq-flow[Cohérence],
      [$arrow.r$],
      dq-flow[Complétude],
    )
  ]

  #table(
    columns: (auto, 1fr),
    inset: 10pt,
    stroke: 0.5pt + luma(170),
    align: left + horizon,
    fill: (x, y) => if y == 0 { luma(232) },
    [*Facette(s)*], [*Effet de bord de son amélioration*],
    [Conformité, Hétérogénéité], [La validité des valeurs et de leur échelle conditionne les statistiques.],
    [Unicité], [Les doublons biaisent les statistiques de groupe.],
    [Cohérence], [Détection de règles métier candidates, pour choisir les méthodes d'imputation.],
    [Complétude], [Les valeurs invalides non imputables peuvent être mises à `NULL`.],
  )
]

#let ev-up(d) = text(fill: dq-green, weight: "bold")[+#d]
#let ev-eq = text(fill: luma(110), weight: "bold")[=]

#slide(title: "Évolution des scores après chaque amélioration")[
  #v(1fr)
  #layout(size => context {
    let iw = size.width * 0.6
    let img = image("../img/evolution_amelioration.png", width: iw)
    let h = measure(img).height
    let rows = (
      ([Conformité], [82,0 %], [92,0 %], ev-up[10,1]),
      ([Unicité], [88,1 %], [95,2 %], ev-up[7,1]),
      ([Cohérence], [62,2 %], [66,7 %], ev-up[4,4]),
      ([Complétude], [92,9 %], [94,2 %], ev-up[1,3]),
      ([Hétérogénéité], [50,0 %], [50,0 %], ev-eq),
    )
    grid(
      columns: (iw, 1fr),
      column-gutter: 1.2em,
      row-gutter: 0.5em,
      img,
      block(height: h, {
        set text(size: 15pt)
        table(
          columns: (1fr, auto, auto, auto),
          rows: (1fr,) * 7,
          inset: (x: 6pt, y: 0pt),
          stroke: none,
          align: (x, y) => if x == 0 { left + horizon } else { right + horizon },
          fill: (x, y) => if y == 0 { luma(232) } else if y == 6 { luma(246) },
          table.hline(stroke: 0.6pt + luma(150)),
          [*Facette*], [*Avant*], [*Après*], [*Écart*],
          table.hline(stroke: 0.6pt + luma(150)),
          ..rows.flatten(),
          table.hline(stroke: 0.6pt + luma(150)),
          [*Moyenne*], [*75,1 %*], [*79,6 %*], ev-up[4,6],
          table.hline(stroke: 0.6pt + luma(150)),
        )
      }),
      align(center, text(size: 12pt, fill: luma(90))[
        Origine $->$ Format $->$ Labels $->$ Hétérogénéité $->$ Unicité $->$ Complétude
      ]),
      align(center, text(size: 12pt, fill: luma(90))[Écart en points de pourcentage]),
    )
  })
  #v(1fr)
]

#slide(title: "Problèmes ouverts et perspectives")[
  *Problèmes ouverts* :
  - *Cohérence* :
    - Détection limitée quand les distributions de $x$ et $y$ divergent fortement (ex. `poids_kg` $->$ `dosage_mg`, seule la relation `dosage_mg` $->$ `poids_kg` est détectée)
    - Choix et impact des hyperparamètres pour _t-SNE_, _Theil-Sen_ et _MICE_
    - Nombre de dimensions des embeddings : équilibre entre temps d'exécution contre précision
    - Détection _column oriented_ contre amélioration _row oriented_

  *Perspectives* :
  - Un *Semantic Layer* pour centraliser la définition des métriques et KPI.
]
