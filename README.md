#  TP4 Final  : Traitement de flux de mesures de capteurs avec PySpark Structured Streaming à partir de fichiers déposés progressivement dans HDFS.

## Présentation du Projet
Dans un système de supervision, des fichiers contenant les mesures de plusieurs capteurs
sont déposés régulièrement dans un dossier HDFS.
L’entreprise souhaite exploiter ces données dès leur arrivée afin de :
- surveiller l’évolution des mesures ;
- calculer des indicateurs en continu ;
- détecter rapidement les valeurs anormales ;
- afficher les résultats en temps quasi réel.

L’objectif est donc de mettre en place une application PySpark Structured Streaming
capable de lire automatiquement les nouveaux fichiers CSV déposés dans HDFS et de traiter
ces données en flux quasi temps réel.
## 3. Objectifs

À la fin de ce TP, l’étudiant doit être capable de :
- comprendre le principe de Spark Structured Streaming ;
- utiliser HDFS comme source de streaming ;
- développer une application streaming avec PySpark ;
- définir un schéma explicite pour lire des fichiers CSV ;
- réaliser des traitements et des agrégations sur un flux ;
- configurer un checkpoint ;
- détecter des valeurs anormales ;
- exécuter une application PySpark avec spark-submit.
-
## Simulation
### hdfs dfs -put /capteurs_1.csv /streaming/capteurs
<img src="captures/1.png">

### hdfs dfs -put /capteurs_2.csv /streaming/capteurs
<img src="captures/2.png">

###hdfs dfs -put /capteurs_3.csv /streaming/capteurs
<img src="captures/3.png">

###Résultat après le dépôt du fichier captures_1.csv
<img src="captures/4.png">

###Résultat après le dépôt du fichier captures_2.csv
<img src="captures/5.png">

####Résultat après le dépôt du fichier captures_3.csv
<img src="captures/6.png">

