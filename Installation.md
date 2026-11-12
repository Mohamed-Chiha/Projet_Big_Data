
# Installation - Projet Big Data GlobalTech

Ce guide détaille l'installation de l'environnement nécessaire à l'exécution du cluster **Hadoop / Spark GlobalTech** sur Windows, Linux et macOS.

L'objectif est de permettre à chaque membre du projet de préparer son environnement, indépendamment de son système d'exploitation.

Une fois l'installation terminée, suivre le [Guide du cluster](docker/GUIDE_CLUSTER.md) pour construire, démarrer et utiliser les services.

---

## 1. Prérequis

### 1.1. Configuration recommandée

| Élément | Configuration recommandée |
|---|---|
| Système | Windows 11, Ubuntu Linux ou macOS |
| Processeur | 64 bits, compatible avec Docker |
| RAM | 16 Go minimum recommandés |
| Stockage | 20 Go libres minimum, davantage conseillé |
| Connexion | Internet nécessaire à l'installation |
| Outils | Git, Docker et Docker Compose v2 |

Le cluster comprend neuf conteneurs dont les limites mémoire cumulées représentent environ **12 Gio**.

Ces limites ne correspondent pas à une consommation permanente, mais une mémoire insuffisante peut provoquer des ralentissements ou l'arrêt de certains services.

### 1.2. Technologies utilisées

| Technologie | Version du projet |
|---|---|
| Hadoop | 3.3.6 |
| Apache Spark | 3.5.1 |
| Java | 11 |
| Python | 3 (base Ubuntu 22.04) |
| Docker Compose | v2 |

**Java, Hadoop, Spark et Python sont installés dans l'image Docker.**

Il n'est donc pas nécessaire de les installer manuellement sur la machine hôte.

---

## 2. Installation sur Windows 11

Sous Windows, le projet utilise **Ubuntu avec WSL2** et **Docker Desktop**.

Toutes les commandes du projet seront exécutées depuis Ubuntu, et non depuis PowerShell ou Git Bash.

### 2.1. Installer WSL2 et Ubuntu

Ouvrir **PowerShell en administrateur**.

Installer WSL2 et Ubuntu :

```powershell
wsl --install -d Ubuntu
```

Mettre WSL à jour :

```powershell
wsl --update
```

Redémarrer Windows si nécessaire :

```powershell
Restart-Computer
```

Après le redémarrage, ouvrir **Ubuntu** depuis le menu Démarrer.

Lors du premier lancement, créer un utilisateur Linux et définir son mot de passe.

Vérifier ensuite l'installation dans PowerShell :

```powershell
wsl --list --verbose
```

Résultat attendu :

```text
NAME      STATE      VERSION
Ubuntu    Running    2
```

La distribution doit utiliser la version **WSL2**.

Si elle utilise WSL1 :

```powershell
wsl --set-version Ubuntu 2
```

Adapter `Ubuntu` si la distribution possède un autre nom.

### 2.2. Installer Docker Desktop

Télécharger Docker Desktop :

[Docker Desktop - Windows](https://docs.docker.com/desktop/setup/install/windows-install/)

Après l'installation :

1. Lancer Docker Desktop.
2. Ouvrir **Settings → General**.
3. Vérifier que `Use WSL 2 based engine` est activé, si cette option est affichée.
4. Ouvrir **Settings → Resources → WSL Integration**.
5. Activer l'intégration pour `Ubuntu`.
6. Cliquer sur **Apply & Restart**.

Attendre que le moteur Docker soit opérationnel.

> **Important :** ne pas installer Docker Engine séparément dans Ubuntu sous WSL2. Docker Desktop fournit déjà le moteur nécessaire.

### 2.3. Configurer la mémoire WSL2

Par défaut, WSL2 peut limiter la mémoire disponible pour les conteneurs.

Dans **PowerShell**, ouvrir le fichier de configuration :

```powershell
notepad "$env:USERPROFILE\.wslconfig"
```

Créer le fichier s'il n'existe pas et ajouter :

```ini
[wsl2]
memory=10GB
```

Si une section `[wsl2]` existe déjà, ajouter simplement le paramètre `memory` dans cette section.

Cette configuration autorise WSL2 à utiliser jusqu'à **10 Go de RAM**.

> Cette valeur constitue un plafond, pas une réservation permanente. Elle peut être augmentée selon la RAM disponible. Le cluster pouvant atteindre environ 12 Gio de consommation cumulée, 10 Go peuvent être insuffisants pour certains traitements.

Pour appliquer les modifications, fermer Docker Desktop, puis exécuter dans PowerShell :

```powershell
wsl --shutdown
```

Redémarrer ensuite Docker Desktop et Ubuntu.

### 2.4. Préparer Ubuntu

Ouvrir le terminal **Ubuntu**.

Mettre à jour les paquets :

```bash
sudo apt update && sudo apt upgrade -y
```

Installer Git et les outils nécessaires :

```bash
sudo apt install -y git curl ca-certificates
```

Vérifier les installations :

```bash
git --version
docker --version
docker compose version
```

Tester la connexion au moteur Docker :

```bash
docker info
```

Si la commande fonctionne sans erreur, l'environnement Windows/WSL2 est prêt.

**Poursuivre à la [section 5 - Récupération du projet](#5-récupération-du-projet).**

---

## 3. Installation sur Linux

Cette procédure est destinée à **Ubuntu Linux natif**.

Pour les autres distributions (Debian, Fedora, etc.), consulter la [documentation officielle Docker Engine](https://docs.docker.com/engine/install/).

### 3.1. Mettre à jour le système

Ouvrir un terminal et exécuter :

```bash
sudo apt update && sudo apt upgrade -y
```

Installer Git et les dépendances nécessaires :

```bash
sudo apt install -y git ca-certificates curl
```

### 3.2. Installer Docker Engine

Si Docker Engine et Docker Compose v2 sont déjà installés et fonctionnels, passer directement à la section 3.3.

Les commandes suivantes correspondent à une nouvelle installation sur Ubuntu.

Avant de commencer, vérifier l'absence d'anciens paquets Docker incompatibles avec les paquets officiels :

[Docker — Conflits de paquets](https://docs.docker.com/engine/install/ubuntu/#uninstall-old-versions)

Ajouter la clé officielle Docker :

```bash
sudo install -m 0755 -d /etc/apt/keyrings

sudo curl -fsSL \
  https://download.docker.com/linux/ubuntu/gpg \
  -o /etc/apt/keyrings/docker.asc

sudo chmod a+r /etc/apt/keyrings/docker.asc
```

Configurer le dépôt Docker :

```bash
sudo tee /etc/apt/sources.list.d/docker.sources > /dev/null <<EOF
Types: deb
URIs: https://download.docker.com/linux/ubuntu
Suites: $(. /etc/os-release && echo "${UBUNTU_CODENAME:-$VERSION_CODENAME}")
Components: stable
Architectures: $(dpkg --print-architecture)
Signed-By: /etc/apt/keyrings/docker.asc
EOF
```

Installer Docker Engine et Docker Compose :

```bash
sudo apt update

sudo apt install -y \
  docker-ce \
  docker-ce-cli \
  containerd.io \
  docker-buildx-plugin \
  docker-compose-plugin
```

### 3.3. Démarrer Docker

Activer et démarrer le service :

```bash
sudo systemctl enable --now docker
```

Vérifier son état :

```bash
sudo systemctl status docker --no-pager
```

Résultat attendu :

```text
Active: active (running)
```

### 3.4. Utiliser Docker sans sudo

Cette étape est facultative, mais permet d'utiliser les commandes du projet sans privilèges supplémentaires à chaque exécution.

Ajouter l'utilisateur au groupe Docker :

```bash
sudo usermod -aG docker "$USER"
```

Appliquer les nouveaux droits :

```bash
newgrp docker
```

Vérifier :

```bash
docker info
```

> **Sécurité :** l'appartenance au groupe `docker` accorde des privilèges équivalents à ceux de `root`. Sur une machine partagée ou administrée, vérifier que cette configuration est autorisée.

### 3.5. Vérifier l'installation

```bash
git --version
docker --version
docker compose version
```

Si les commandes fonctionnent, l'environnement Linux est prêt.

**Poursuivre à la [section 5 - Récupération du projet](#5-récupération-du-projet).**

---

## 4. Installation sur macOS

Sur macOS, le projet utilise **Docker Desktop** pour exécuter les conteneurs Linux.

WSL2 n'est pas nécessaire.

### 4.1. Installer Git

Ouvrir le terminal macOS.

Vérifier si Git est installé :

```bash
git --version
```

Si Git est absent, installer les outils de développement Apple :

```bash
xcode-select --install
```

Suivre les instructions affichées, puis vérifier à nouveau :

```bash
git --version
```

### 4.2. Installer Docker Desktop

Vérifier l'architecture du Mac :

```bash
uname -m
```

Résultats possibles :

- `arm64` : processeur Apple Silicon.
- `x86_64` : processeur Intel.

Télécharger la version correspondante :

[Docker Desktop - macOS](https://docs.docker.com/desktop/setup/install/mac-install/)

Procédure :

1. Télécharger le fichier `Docker.dmg`.
2. Ouvrir le fichier téléchargé.
3. Déplacer Docker dans le dossier **Applications**.
4. Lancer Docker Desktop.
5. Terminer l'assistant d'installation.
6. Attendre le démarrage du moteur Docker.

### 4.3. Configurer les ressources Docker

Dans Docker Desktop :

1. Ouvrir **Settings → Resources → Advanced**.
2. Vérifier la mémoire allouée à la machine virtuelle Docker.
3. Adapter la limite mémoire aux capacités du Mac.
4. Appliquer les modifications si nécessaire.

Pour ce projet, une limite proche de **10 à 12 Go** peut être adaptée si le Mac possède suffisamment de RAM physique.

### 4.4. Vérifier Docker

Depuis le terminal macOS :

```bash
docker --version
docker compose version
docker info
```

Si les commandes fonctionnent, l'environnement macOS est prêt.

**Poursuivre à la [section 5 - Récupération du projet](#5-récupération-du-projet).**

---

## 5. Récupération du projet

Cette étape est commune aux trois systèmes.

Utiliser :

- **Windows** : le terminal Ubuntu (WSL2).
- **Linux** : le terminal Linux.
- **macOS** : le terminal macOS.

### 5.1. Choisir le dossier de travail

Se placer dans le dossier utilisateur :

```bash
cd ~
```

Vérifier le chemin :

```bash
pwd
```

Sous Linux et WSL2, le résultat doit correspondre à un chemin de type :

```text
/home/utilisateur
```

Sous macOS :

```text
/Users/utilisateur
```

> **Windows/WSL2 :** il est recommandé de conserver le dépôt dans le système de fichiers Linux (`/home/...`) plutôt que sous `/mnt/c/...`. Cela améliore les performances des opérations Docker sur les fichiers du projet.

### 5.2. Cloner le dépôt GitHub

Pour un dépôt public, utiliser HTTPS :

```bash
git clone https://github.com/Mohamed-Chiha/Projet_Big_Data.git
```

Si le dépôt est privé, le compte GitHub doit disposer des droits d'accès nécessaires.

GitHub n'accepte pas les mots de passe classiques pour les opérations Git en HTTPS. Une authentification SSH ou un token d'accès personnel est nécessaire.

#### Configuration SSH (si nécessaire)

Vérifier si une clé SSH existe déjà :

```bash
ls -la ~/.ssh/
```

Si aucune clé utilisable n'est configurée, en générer une :

```bash
ssh-keygen -t ed25519 -C "VOTRE_EMAIL_GITHUB"
```

Accepter le chemin par défaut et, de préférence, définir une phrase secrète.

Démarrer l'agent SSH et ajouter la clé :

```bash
eval "$(ssh-agent -s)"
ssh-add ~/.ssh/id_ed25519
```

Afficher la clé publique :

```bash
cat ~/.ssh/id_ed25519.pub
```

Copier la clé affichée, puis l'ajouter dans GitHub :

[GitHub - SSH and GPG keys](https://github.com/settings/keys)

Tester la connexion :

```bash
ssh -T git@github.com
```

Lors de la première connexion, vérifier l'empreinte du serveur avec les [empreintes officielles GitHub](https://docs.github.com/en/authentication/keeping-your-account-and-data-secure/githubs-ssh-key-fingerprints).

Cloner ensuite le projet avec SSH :

```bash
git clone git@github.com:Mohamed-Chiha/Projet_Big_Data.git
```

> Ne pas exécuter les deux commandes de clonage : choisir HTTPS ou SSH. Si le dépôt existe déjà localement, utiliser directement ce dossier.
>
> Sous Windows, une clé créée dans Git Bash n'est pas automatiquement disponible dans Ubuntu/WSL2.

### 5.3. Vérifier le dépôt

Accéder au projet :

```bash
cd ~/Projet_Big_Data
```

Afficher son contenu :

```bash
ls -la
```

Vérifier le dossier Docker :

```bash
ls -la docker/
```

Le dossier `docker/` doit contenir au minimum :

```text
docker/
├── Dockerfile
├── docker-compose.yml
├── entrypoint.sh
├── GUIDE_CLUSTER.md
└── conf/
    ├── core-site.xml
    ├── hdfs-site.xml
    ├── yarn-site.xml
    ├── mapred-site.xml
    └── spark-defaults.conf
```

Les cinq fichiers de configuration du dossier `conf/` sont nécessaires à la construction de l'image Docker.

---

## 6. Vérification finale de l'environnement

Avant de lancer le cluster, vérifier que Docker fonctionne correctement.

Sur Windows et macOS, Docker Desktop doit être démarré.

Sur Linux, le service Docker Engine doit être actif.

### 6.1. Tester le moteur Docker

Exécuter :

```bash
docker info
```

Puis lancer un conteneur de test :

```bash
docker run --rm hello-world
```

Résultat attendu :

```text
Hello from Docker!
```

Ce message confirme que Docker peut télécharger et exécuter une image.

### 6.2. Vérifier Docker Compose

Se placer dans le dossier Docker :

```bash
cd ~/Projet_Big_Data/docker
```

Vérifier la configuration :

```bash
docker compose config
```

Afficher les services :

```bash
docker compose config --services
```

Résultat attendu : neuf services.

```text
namenode
datanode1
datanode2
datanode3
resourcemanager
nodemanager1
nodemanager2
historyserver
client
```

L'ordre d'affichage peut varier.

Si la configuration est valide, **l'installation est terminée**.

La construction de l'image `globaltech/hadoop:1.0`, le lancement des conteneurs et les tests Hadoop/Spark sont décrits dans le document suivant :

**[GUIDE_CLUSTER.md - Lancement et exploitation du cluster](docker/GUIDE_CLUSTER.md)**

---

## 7. Dépannage de l'installation

Cette section concerne uniquement les problèmes d'installation et d'accès à l'environnement.

Les erreurs de fonctionnement Hadoop, HDFS, YARN ou Spark sont traitées dans le [Guide du cluster](docker/GUIDE_CLUSTER.md).

| Problème | Cause probable | Solution |
|---|---|---|
| `dockerDesktopLinuxEngine` introuvable | Docker Desktop n'est pas démarré | Démarrer Docker Desktop et vérifier le moteur Linux |
| `Cannot connect to the Docker daemon` | Moteur Docker inaccessible | Vérifier Docker Desktop ou le service Docker Engine |
| Docker fonctionne sous Windows mais pas dans Ubuntu | Intégration WSL désactivée | Activer Ubuntu dans Docker Desktop → WSL Integration |
| `permission denied` sur le socket Docker | Utilisateur Linux sans droits Docker | Vérifier les droits ou utiliser `sudo` |
| `Password authentication is not supported` | Authentification HTTPS avec un mot de passe GitHub | Configurer SSH ou utiliser un token |
| `Repository not found` | URL incorrecte ou accès non autorisé | Vérifier l'URL et les permissions GitHub |
| `docker compose` introuvable | Plugin Compose absent | Installer ou réinstaller Docker Compose v2 |
| Erreur sur `COPY conf/...` pendant le build | Fichier de configuration absent | Vérifier le contenu de `docker/conf/` |

### Redémarrer WSL2

Sous Windows, si Docker ne parvient plus à communiquer avec Ubuntu :

1. Fermer Docker Desktop.
2. Ouvrir PowerShell.
3. Exécuter :

```powershell
wsl --shutdown
```

4. Redémarrer Docker Desktop et Ubuntu.

### Vérifier Docker sur Linux

```bash
sudo systemctl status docker
```

Si le service est arrêté :

```bash
sudo systemctl start docker
```

---

## 8. Documentation officielle

Les procédures d'installation reposent sur les documentations officielles suivantes :

- [Microsoft - Installation de WSL2](https://learn.microsoft.com/fr-fr/windows/wsl/install)
- [Microsoft - Configuration de WSL2](https://learn.microsoft.com/fr-fr/windows/wsl/wsl-config)
- [Docker - Intégration WSL2](https://docs.docker.com/desktop/features/wsl/)
- [Docker - Installation Windows](https://docs.docker.com/desktop/setup/install/windows-install/)
- [Docker - Installation Ubuntu](https://docs.docker.com/engine/install/ubuntu/)
- [Docker - Installation macOS](https://docs.docker.com/desktop/setup/install/mac-install/)
- [GitHub - Authentification SSH](https://docs.github.com/en/authentication/connecting-to-github-with-ssh)

---

**Étape suivante :** [Construire et démarrer le cluster Hadoop/Spark](docker/GUIDE_CLUSTER.md).
