SHELL := /bin/bash
COMPOSE := docker compose
CORPUS_DIR ?= ../emcali-corpus/data

.PHONY: help build init up down ps logs trigger unpause run sample full dw warehouse clean lint

help:
	@echo "Objetivos disponibles:"
	@echo "  make build      Construye la imagen de Airflow con bs4/lxml/psycopg"
	@echo "  make init       Inicializa la metadata DB y el usuario admin"
	@echo "  make up         Levanta Airflow + warehouse"
	@echo "  make sample     Usa la muestra de 30 documentos (por defecto)"
	@echo "  make full       Importa los 478 documentos (CORPUS_DIR=...)"
	@echo "  make trigger    Dispara el DAG emcali_medallion_etl"
	@echo "  make run        Despausa y dispara el DAG"
	@echo "  make dw         Consulta el warehouse desde el contenedor"
	@echo "  make warehouse  Abre psql contra el warehouse"
	@echo "  make logs       Logs del scheduler"
	@echo "  make ps         Estado de los contenedores"
	@echo "  make down       Detiene los contenedores (conserva volumenes)"
	@echo "  make clean      down -v (ELIMINA metadata, warehouse y modelos)"

build:
	$(COMPOSE) build

init:
	$(COMPOSE) up airflow-init

up:
	$(COMPOSE) up -d

down:
	$(COMPOSE) down

ps:
	$(COMPOSE) ps

logs:
	$(COMPOSE) logs -f --tail=100 airflow-scheduler

sample:
	python3 scripts/importar_corpus.py --modo sample
	EMCALI_DATA_DIR=/opt/airflow/emcali/data $(COMPOSE) up -d --force-recreate

full:
	python3 scripts/importar_corpus.py --modo full --origen $(CORPUS_DIR)
	EMCALI_DATA_DIR=/opt/airflow/emcali/data_full $(COMPOSE) up -d --force-recreate

unpause:
	$(COMPOSE) exec -T airflow-scheduler airflow dags unpause emcali_medallion_etl

trigger:
	$(COMPOSE) exec -T airflow-scheduler airflow dags trigger emcali_medallion_etl

run: unpause trigger

dw:
	$(COMPOSE) exec -T airflow-worker python /opt/airflow/scripts/consultar_warehouse.py

warehouse:
	$(COMPOSE) exec -T warehouse psql -U $${WAREHOUSE_USER:-emcali} -d $${WAREHOUSE_DB:-emcali}

clean:
	$(COMPOSE) down -v
