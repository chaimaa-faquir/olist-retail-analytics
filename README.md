# Analyse e-commerce de bout en bout dans Microsoft Fabric (Olist)

**Microsoft Fabric · Lakehouse (Bronze / Silver / Gold) · PySpark · Delta · SQL analytics endpoint · Direct Lake · DAX · Power BI**

> **En bref.** Sur les **99 441 commandes** d'une marketplace brésilienne (2016-2018, R$ 13,59 M de chiffre
> d'affaires), j'ai construit dans Microsoft Fabric toute la chaîne, des fichiers CSV bruts au rapport Power BI.
> Le résultat principal : **la livraison pilote la satisfaction client**. Une commande livrée à temps obtient
> **4,3/5** en moyenne, une commande en retard **2,3/5** ; **62 %** des commandes en retard reçoivent une note de
> 1 ou 2 étoiles, contre **9 %** des commandes livrées à temps.

![Satisfaction client](images/03_customer_satisfaction.png)

*English summary: end-to-end retail analytics built in Microsoft Fabric on the public Olist dataset (99,441 orders,
R$ 13.59M revenue). Raw CSVs land in a Bronze lakehouse, PySpark notebooks clean them into Silver Delta tables and
model a Gold star schema, a Direct Lake semantic model exposes DAX measures, and a 3-page Power BI report answers the
business questions. Key finding: delivery drives satisfaction. On-time orders score 4.3/5 vs 2.3/5 for late ones,
and 62% of late orders get a 1-2 star review vs 9% of on-time orders.*

## Questions métier

1. Où se fait le chiffre d'affaires (régions, catégories, vendeurs) ?
2. Les délais de livraison sont-ils maîtrisés, et où se situent les retards ?
3. Qu'est-ce qui fait baisser la satisfaction client ?

## Ce que j'ai trouvé

1. **Le chiffre d'affaires est très concentré.** L'État de São Paulo (SP) pèse **38 %** du chiffre d'affaires, devant
   Rio de Janeiro (13 %) et le Minas Gerais (12 %). Côté catégories, beauté & santé (9 %) et montres & cadeaux (9 %)
   arrivent en tête.
2. **Les livraisons prennent 12,5 jours en moyenne et 6,8 % arrivent après la date promise.** Le taux de retard est
   d'environ 3 à 6 % la plupart des mois, mais il monte à **12 % en novembre 2017** (Black Friday) et à **19 % en
   mars 2018**. L'écart géographique est fort : **8,7 jours** pour un client de São Paulo, **29 jours** pour un
   client de Roraima (RR), dans le nord du pays.
3. **La livraison pilote la satisfaction.** Note moyenne de **4,3/5** pour une commande à temps, **2,3/5** en retard
   et **1,8/5** pour une commande jamais livrée. Les deux creux de la note moyenne (novembre 2017, mars 2018)
   tombent exactement sur les deux pics de retard.

## Recommandations

1. **Suivre le taux de retard comme un indicateur de satisfaction**, pas seulement logistique, avec une alerte
   quand il dépasse son niveau habituel (environ 5 %).
2. **Anticiper les pics d'activité** (Black Friday, début d'année) : renfort transporteurs et dates de livraison
   promises plus prudentes sur ces périodes.
3. **Revoir la promesse de délai dans le nord et le nord-est**, où les délais réels dépassent largement ceux du
   sud-est : mieux vaut annoncer un délai plus long et le tenir.

## Le rapport Power BI

**Ventes** : chiffre d'affaires, commandes, régions, catégories et vendeurs.

![Ventes](images/01_sales_overview.png)

**Livraison** : délai moyen, taux de retard par mois et délai par État.

![Livraison](images/02_delivery_performance.png)

Les trois pages partagent des filtres synchronisés (année, État du client).

## Architecture

```
CSV Olist (9 fichiers)
   │  chargés dans OneLake
   ▼
lh_bronze  ── fichiers bruts (Files/olist/)
   │  notebook PySpark : lecture, typage, dédoublonnage
   ▼
lh_silver  ── 9 tables Delta nettoyées
   │  notebook PySpark : modélisation en étoile
   ▼
lh_gold    ── 2 tables de faits + 4 dimensions
   │  Direct Lake
   ▼
sm_olist   ── modèle sémantique, relations en étoile, mesures DAX
   │
   ▼
rpt_olist  ── rapport Power BI (3 pages)
```

| Couche | Tables | Grain |
|---|---|---|
| Gold | `fact_sales` (112 650 lignes) | un article vendu |
| Gold | `fact_orders` (99 441 lignes) | une commande : dates, délai, retard, statut de livraison, note, paiement |
| Gold | `dim_customer`, `dim_seller`, `dim_product`, `dim_date` | dimensions (catégories traduites en anglais, calendrier continu) |

Deux tables de faits, car les questions n'ont pas le même grain : le chiffre d'affaires se calcule par article,
les délais et la satisfaction par commande.

## Points de qualité des données traités

- **Avis clients sur plusieurs lignes** : lu tel quel, le fichier des avis donnait 104 162 lignes au lieu de 99 224,
  car certains commentaires contiennent des retours à la ligne. Corrigé avec les options `multiLine` et `escape`,
  puis vérifié (notes de 1 à 5 uniquement, total exact).
- **Doublons de géolocalisation** : 1 000 163 lignes ramenées à 738 332 après dédoublonnage.
- **Commandes jamais livrées** (2 965) : gardées dans le modèle avec un statut « Not delivered » plutôt que
  supprimées, car elles ont la pire note moyenne (1,8/5).
- **Montants en réais brésiliens (R$)**, et non en dollars.

## Mesures DAX

Les mesures sont dans [`dax/measures.dax`](dax/measures.dax), par exemple :

```dax
% Late =
DIVIDE (
    CALCULATE ( COUNTROWS ( fact_orders ), fact_orders[is_late] = TRUE () ),
    COUNT ( fact_orders[delivered_date] )
)
```

Le taux de retard se calcule sur les commandes livrées uniquement : une commande jamais livrée n'a pas de date de
livraison et ne peut être ni à l'heure ni en retard.

## Contenu du dépôt

```
notebooks/   notebook PySpark Fabric (Bronze → Silver → Gold)
sql/         requête sur le SQL analytics endpoint de lh_silver
dax/         mesures du modèle sémantique
images/      pages du rapport Power BI
```

## Reproduire le projet

1. Télécharger le jeu de données public
   [Brazilian E-Commerce Public Dataset by Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce)
   (Kaggle, licence CC BY-NC-SA 4.0). Les fichiers ne sont pas inclus dans ce dépôt.
2. Dans un espace de travail Fabric, créer trois lakehouses `lh_bronze`, `lh_silver` et `lh_gold`, puis déposer les
   9 CSV dans `lh_bronze` sous `Files/olist/`.
3. Importer le notebook `notebooks/nb_01_explore.ipynb`, l'attacher aux trois lakehouses et l'exécuter.
4. Créer un modèle sémantique Direct Lake sur les 6 tables de `lh_gold`, relier les dimensions aux faits et ajouter
   les mesures de `dax/measures.dax`.

## Auteure

**Chaimaa Faquir**, Data Analyst, certifiée Microsoft PL-300 (Power BI Data Analyst) et DP-600 (Fabric Analytics
Engineer). [LinkedIn](https://www.linkedin.com/in/chaimaa-faquir) · [GitHub](https://github.com/chaimaa-faquir)
