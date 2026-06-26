#!/bin/bash
# Télécharge le jeu de données MovieLens ml-latest-small (~1 Mo, ~100k notes)
set -e
cd "$(dirname "$0")"

URL="https://files.grouplens.org/datasets/movielens/ml-latest-small.zip"
ZIP="ml-latest-small.zip"

if [ -d "ml-latest-small" ]; then
    echo "Le dossier ml-latest-small existe déjà, rien à faire."
    exit 0
fi

echo "Téléchargement de MovieLens ml-latest-small..."
curl -L -o "$ZIP" "$URL"

echo "Extraction..."
unzip -o "$ZIP"
rm "$ZIP"

echo "OK. Fichiers disponibles dans data/ml-latest-small/"
ls -la ml-latest-small/
