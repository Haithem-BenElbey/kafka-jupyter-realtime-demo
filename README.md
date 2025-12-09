# 🚀 Kafka Real-Time Streaming avec Jupyter Notebook

![Kafka](https://img.shields.io/badge/Kafka-3.9.1-blue)
![Python](https://img.shields.io/badge/Python-3.10+-green)
![Jupyter](https://img.shields.io/badge/Jupyter-Lab-orange)

> Projet de streaming temps réel utilisant un cluster Kafka 3 nœuds avec production/consommation de données depuis Jupyter Notebook et visualisation interactive.

---

## 📋 Description du projet

Ce projet implémente une **architecture distribuée de streaming temps réel** avec :

- ✅ **Cluster Kafka** : 3 brokers avec haute disponibilité
- ✅ **Zookeeper** : Coordination du cluster sur 2 nœuds
- ✅ **Topic répliqué** : 3 partitions avec facteur de réplication = 3
- ✅ **Producer Python** : Génération de données aléatoires
- ✅ **Consumer Python** : Consommation en temps réel
- ✅ **Visualisation interactive** : Graphiques mis à jour en direct avec Matplotlib

---

## 🏗️ Architecture du cluster

```
┌─────────────────────────────────────────────────────────┐
│                    Cluster Kafka                         │
├─────────────────────────────────────────────────────────┤
│                                                           │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐  │
│  │  Broker 1    │  │  Broker 2    │  │  Broker 3    │  │
│  │ 192.168.10.7 │  │ 192.168.10.8 │  │ 192.168.10.9 │  │
│  │   :9092      │  │   :9092      │  │   :9092      │  │
│  │ + Zookeeper  │  │ + Zookeeper  │  │              │  │
│  │   :2181      │  │   :2181      │  │              │  │
│  └──────────────┘  └──────────────┘  └──────────────┘  │
│                                                           │
│         Topic: INGTopic (3 partitions, RF=3)             │
└─────────────────────────────────────────────────────────┘
                            │
                            ▼
              ┌─────────────────────────────┐
              │    Jupyter Notebook         │
              │  (192.168.10.7:8888)        │
              ├─────────────────────────────┤
              │ Producer → Consumer → Graph │
              └─────────────────────────────┘
```

### Configuration technique

| Composant | Valeur |
|-----------|---------|
| **Topic** | INGTopic |
| **Partitions** | 3 |
| **Replication Factor** | 3 |
| **Min In-Sync Replicas** | 1 |

---

## 🔧 Prérequis

- **OS** : Linux (Ubuntu 20.04+ recommandé)
- **Java** : OpenJDK 8 ou 11
- **Python** : 3.10+
- **Kafka** : 3.9.1
- **RAM** : Minimum 4 GB par machine
- **Réseau** : 3 machines en réseau local (réseau privé hote)

---

## 📥 Installation

### 1. Installation de Java

Sur **toutes les machines** :

```bash
sudo apt update
sudo apt install openjdk-11-jdk -y
java -version
```

### 2. Installation de Kafka

Sur **toutes les machines** :

```bash
# Télécharger Kafka
cd /opt
sudo wget https://downloads.apache.org/kafka/3.9.1/kafka_2.13-3.9.1.tgz

# Extraire
sudo tar -xzf kafka_2.13-3.9.1.tgz
sudo mv kafka_2.13-3.9.1 kafka

# Créer les répertoires
sudo mkdir -p /opt/kafka/logs
sudo mkdir -p /opt/kafka/zookeeper-data
sudo chown -R $USER:$USER /opt/kafka
```

---

## ⚙️ Configuration

### Configuration Zookeeper

Sur **Broker 1** et **Broker 2** :

Éditer `/opt/kafka/config/zookeeper.properties` :

```properties
dataDir=/opt/kafka/zookeeper-data
clientPort=2181
maxClientCnxns=0
admin.enableServer=false

# Cluster Zookeeper
server.1=192.168.10.7:2888:3888
server.2=192.168.10.8:2888:3888
```

Créer l'identifiant du serveur :

```bash
# Sur Broker 1
echo "1" > /opt/kafka/zookeeper-data/myid

# Sur Broker 2
echo "2" > /opt/kafka/zookeeper-data/myid
```

### Configuration Kafka Broker 1 (192.168.10.7)

Éditer `/opt/kafka/config/server.properties` :

```properties
broker.id=1
listeners=PLAINTEXT://192.168.10.7:9092
advertised.listeners=PLAINTEXT://192.168.10.7:9092
log.dirs=/opt/kafka/logs
zookeeper.connect=192.168.10.7:2181,192.168.10.8:2181

num.partitions=3
default.replication.factor=2
min.insync.replicas=1

log.retention.hours=168
compression.type=snappy
auto.create.topics.enable=false
```

### Configuration Kafka Broker 2 (192.168.10.8)

Identique au Broker 1, modifier uniquement :

```properties
broker.id=2
listeners=PLAINTEXT://192.168.10.8:9092
advertised.listeners=PLAINTEXT://192.168.10.8:9092
```

### Configuration Kafka Broker 3 (192.168.10.9)

Identique au Broker 1, modifier uniquement :

```properties
broker.id=3
listeners=PLAINTEXT://192.168.10.9:9092
advertised.listeners=PLAINTEXT://192.168.10.9:9092
zookeeper.connect=192.168.10.7:2181,192.168.10.8:2181
```

---

## 🚀 Démarrage du cluster

### 1. Démarrer Zookeeper

Sur **Broker 1** et **Broker 2** :

```bash
zkServer.sh start
```

Vérifier :

```bash
jps | grep QuorumPeerMain
```

### 2. Démarrer Kafka

Sur **tous les brokers** :

```bash
/opt/kafka/bin/kafka-server-start.sh -daemon /opt/kafka/config/server.properties
```

Vérifier :

```bash
jps | grep Kafka
```

### 3. Vérifier le cluster

```bash
/opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server 192.168.10.7:9092
```

---

## 📓 Installation de Jupyter Lab

Sur **Broker 1** (192.168.10.7) :

```bash
# Installer Python et pip
sudo apt install python3-pip python3-venv -y

# Créer l'environnement virtuel
python3 -m venv ~/jupyter-env
source ~/jupyter-env/bin/activate

# Installer les dépendances
pip install jupyterlab kafka-python matplotlib ipympl

# Lancer Jupyter Lab
jupyter lab --ip=0.0.0.0 --port=8888 --no-browser
```

Accéder à Jupyter via : `http://192.168.10.7:8888`

---

## 💻 Utilisation du Notebook

### 1. Créer le topic (optionnel)

Le notebook crée automatiquement le topic, mais vous pouvez le créer manuellement :

```bash
/opt/kafka/bin/kafka-topics.sh \
  --create \
  --topic INGTopic \
  --bootstrap-server 192.168.10.7:9092 \
  --partitions 3 \
  --replication-factor 3
```

### 2. Ouvrir le notebook

1. Accéder à Jupyter Lab : `http://192.168.10.7:8888`
2. Ouvrir le fichier `demo.ipynb`
3. Exécuter toutes les cellules

### 3. Résultat attendu

Le notebook va :
- ✅ Créer le topic `INGTopic` (si nécessaire)
- ✅ Démarrer un **Producer** qui envoie des nombres aléatoires (0-100)
- ✅ Démarrer un **Consumer** qui reçoit les données
- ✅ Afficher un **graphique en temps réel** mis à jour automatiquement

---

## 📊 Commandes utiles

### Vérifier les topics

```bash
/opt/kafka/bin/kafka-topics.sh \
  --list \
  --bootstrap-server 192.168.10.7:9092
```

### Décrire un topic

```bash
/opt/kafka/bin/kafka-topics.sh \
  --describe \
  --topic INGTopic \
  --bootstrap-server 192.168.10.7:9092
```

### Lister les groupes de consommateurs

```bash
/opt/kafka/bin/kafka-consumer-groups.sh \
  --list \
  --bootstrap-server 192.168.10.7:9092
```

### Vérifier le lag d'un consumer group

```bash
/opt/kafka/bin/kafka-consumer-groups.sh \
  --describe \
  --group my-group \
  --bootstrap-server 192.168.10.7:9092
```

### Arrêter le cluster

```bash
# Arrêter Kafka
/opt/kafka/bin/kafka-server-stop.sh

# Arrêter Zookeeper
zkServer.sh stop
```

---

## 🐛 Dépannage

### Le Producer ne peut pas se connecter

```bash
# Vérifier que Kafka écoute sur le bon port
netstat -tulpn | grep 9092

# Tester la connectivité
telnet 192.168.10.7 9092
```

### Le Consumer ne reçoit pas de messages

```bash
# Vérifier que le topic existe
/opt/kafka/bin/kafka-topics.sh --list --bootstrap-server 192.168.10.7:9092

# Tester avec le consumer console
/opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server 192.168.10.7:9092 \
  --topic INGTopic \
  --from-beginning
```

### Réinitialiser les offsets

```bash
/opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server 192.168.10.7:9092 \
  --group my-group \
  --reset-offsets \
  --to-earliest \
  --topic INGTopic \
  --execute
```

---

## 📚 Ressources

- [Documentation Apache Kafka](https://kafka.apache.org/documentation/)
- [Kafka-Python Documentation](https://kafka-python.readthedocs.io/)
- [Jupyter Lab Documentation](https://jupyterlab.readthedocs.io/)

---

## 👤 Auteur

**Votre Nom**
- GitHub: [Haithem-BenElbey](https://github.com/Haithem-BenElbey)
- LinkedIn: [haithem-ben-elbey](https://www.linkedin.com/in/haithem-ben-elbey/)

---

⭐ **Si ce projet vous a aidé, n'hésitez pas à mettre une étoile !**