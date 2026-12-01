#!/usr/bin/env python
# -*- coding: utf-8 -*-

# AMIU copyleft 2026
# Roberto Marzocchi, Roberta Fagandini

'''
Routine per:
1) scarico vie e civici della liguria da ANNCS
2) update/insert sul DB di SIT
3) Dove fatto il mapping update/insert comuni



----------------------------------------------------------------------------------------
Per fare il mapping bisogna lavorare comune per comune. Per ora fatto Busalla

STEP 1 (similarity sul nome)
select 
--c.descr_comune, 
t.cod_comune,
t.cod_via_anncsu, 
t.cod_via_comune, 
t.odonimo,
v.id_via as id_via_amiu, 
v.nome as v_nome_amiu 
from topo.anncsu_stradario t 
join topo.comuni c on c.cod_istat = lpad(t.cod_istat::text, 6, '0') 
left join topo.vie v on c.id_comune = v.id_comune and similarity(t.odonimo,v.nome) > 0.8
where c.descr_comune ilike 'busalla'
order by cod_via_anncsu

--> da inserire in topo.anncsu_stradario_mapping


STEP 2 MANUALE (su quello che rimane fuori): 
select * 
from topo.anncsu_stradario_mapping asm 
where asm.id_via_amiu is null

PER LO STEP 2 si PUO' PROVARE A CERCARE UNA VIA PER QUEL COMUNE
select * from topo.vie v 
where v.id_comune = 15
and nome ilike '%fabbri%'
order by id_via desc

se il nome è diverso verificarlo tramite gmaps 

--> se sbagliato il nome correggere SIT e STRADE
--> se sbagliato il nome ANNCSU lasciare invariato SIT
--> se via mancante su SIT usare spoon per aggiungere vie


'''


import csv
import datetime
import getopt
import inspect
import os
import os.path
import shutil
import sys
from pathlib import Path
from urllib.request import Request, urlopen
from zipfile import BadZipFile, ZipFile

import psycopg2
import psycopg2.extras

currentdir = os.path.dirname(os.path.realpath(__file__))
parentdir = os.path.dirname(currentdir)
sys.path.append(parentdir)

# libreria per invio mail
import email
#libreria per gestione log
import logging
import mimetypes
import smtplib
import ssl
from email import encoders
from email.message import Message
from email.mime.audio import MIMEAudio
from email.mime.base import MIMEBase
from email.mime.image import MIMEImage
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText

from credenziali import *
from invio_messaggio import *

#from credenziali import db, port, user, pwd, host, user_mail, pwd_mail, port_mail, smtp_mail








#num_giorno=datetime.datetime.today().weekday()
#giorno=datetime.datetime.today().strftime('%A')
path=os.path.dirname(sys.argv[0]) 
nome=os.path.basename(__file__).replace('.py','')
#tmpfolder=tempfile.gettempdir() # get the current temporary directory
logfile='{0}/log/{1}.log'.format(path,nome)
errorfile='{0}/log/error_{1}.log'.format(path,nome)


# ---------------------------------------------------------
# CONFIGURAZIONE
# ---------------------------------------------------------

BASE_DIR = Path("/tmp/anncsu_liguria")

URL_STRADARIO = (
    "https://anncsu.open.agenziaentrate.gov.it/"
    "age-inspire/opendata/anncsu/getds.php?STRAD_LIGU"
)

URL_INDIRIZZARIO = (
    "https://anncsu.open.agenziaentrate.gov.it/"
    "age-inspire/opendata/anncsu/getds.php?INDIR_LIGU"
)


# ---------------------------------------------------------
# DOWNLOAD
# ---------------------------------------------------------

def download_file(url, destinazione, logger):
    destinazione = Path(destinazione)

    logger.info(f"Download: {url}")
    logger.info(f"        -> {destinazione}")

    request = Request(
        url,
        headers={
            "User-Agent": "Mozilla/5.0"
        }
    )

    with urlopen(request, timeout=120) as response:
        with open(destinazione, "wb") as f:
            shutil.copyfileobj(response, f)

    dimensione_mb = destinazione.stat().st_size / (1024 * 1024)

    logger.info(f"Download completato: {dimensione_mb:.2f} MB")

    return destinazione


# ---------------------------------------------------------
# UNZIP
# ---------------------------------------------------------

def unzip_file(zip_path, directory_output, logger):
    zip_path = Path(zip_path)
    directory_output = Path(directory_output)

    directory_output.mkdir(parents=True, exist_ok=True)

    logger.info(f"Estrazione: {zip_path}")

    try:
        with ZipFile(zip_path, "r") as zip_file:

            # Elenco file presenti nello ZIP
            files = zip_file.namelist()

            logger.info("File contenuti nello ZIP:")

            for file in files:
                logger.info(f"  {file}")

            zip_file.extractall(directory_output)

    except BadZipFile:
        raise RuntimeError(
            f"Il file scaricato non e' uno ZIP valido: {zip_path}"
        )

    print(f"Estrazione completata in: {directory_output}")

    return [
        directory_output / file
        for file in files
        if not file.endswith("/")
    ]


from decimal import Decimal, InvalidOperation


def to_decimal(valore):
    if valore is None :
        return None
    else :
        valore = valore.strip()
    return Decimal(valore.replace(",", "."))

def main():

    # Create a custom logger
    logging.basicConfig(
        level=logging.DEBUG,
        handlers=[
        ]
    )

    logger = logging.getLogger()

    # Create handlers
    c_handler = logging.FileHandler(filename=errorfile, encoding='utf-8', mode='w')
    #f_handler = logging.StreamHandler()
    f_handler = logging.FileHandler(filename=logfile, encoding='utf-8', mode='w')


    c_handler.setLevel(logging.ERROR)
    f_handler.setLevel(logging.DEBUG)


    # Add handlers to the logger
    logger.addHandler(c_handler)
    logger.addHandler(f_handler)


    cc_format = logging.Formatter('%(asctime)s\t%(levelname)s\t%(message)s')

    c_handler.setFormatter(cc_format)
    f_handler.setFormatter(cc_format)


    # 
    logging.info('Connessione al db SIT')
    conn = psycopg2.connect(dbname=db,
                        port=port,
                        user=user,
                        password=pwd,
                        host=host)
    curr = conn.cursor()
   


    BASE_DIR.mkdir(parents=True, exist_ok=True)

    dir_stradario = BASE_DIR / "stradario"
    dir_indirizzario = BASE_DIR / "indirizzario"

    dir_stradario.mkdir(exist_ok=True)
    dir_indirizzario.mkdir(exist_ok=True)

    zip_stradario = BASE_DIR / "stradario_liguria.zip"
    zip_indirizzario = BASE_DIR / "indirizzario_liguria.zip"

    # -------------------------
    # STRADARIO
    # -------------------------

    download_file(
        URL_STRADARIO,
        zip_stradario, 
        logger
    )

    files_stradario = unzip_file(
        zip_stradario,
        dir_stradario, 
        logger
    )

    # -------------------------
    # INDIRIZZARIO
    # -------------------------

    download_file(
        URL_INDIRIZZARIO,
        zip_indirizzario,
        logger
    )

    files_indirizzario = unzip_file(
        zip_indirizzario,
        dir_indirizzario,
        logger
    )

    # -------------------------
    # CSV trovati
    # -------------------------

    csv_stradario = [
        f for f in files_stradario
        if f.suffix.lower() == ".csv"
    ]

    csv_indirizzario = [
        f for f in files_indirizzario
        if f.suffix.lower() == ".csv"
    ]

    
        
        
        
    upsert_stradario='''INSERT INTO
    topo.anncsu_stradario (cod_comune,
    cod_istat,
    cod_via_anncsu,
    cod_via_comune,
    odonimo,
    localita,
    accessi,
    dizione_lingua1,
    dizione_lingua2,
    dataora_update)
values(
    %s, %s, %s,
    %s, %s, %s,
    %s, %s, %s,
    now() 
)
on conflict (cod_via_anncsu)
do update
set
    cod_comune = EXCLUDED.cod_comune,
    cod_istat = EXCLUDED.cod_istat,
    cod_via_comune = EXCLUDED.cod_via_comune,
    odonimo = EXCLUDED.odonimo,
    localita = EXCLUDED.localita,
    accessi = EXCLUDED.accessi,
    dizione_lingua1 = EXCLUDED.dizione_lingua1,
    dizione_lingua2 = EXCLUDED.dizione_lingua2,
    dataora_update = EXCLUDED.dataora_update;'''



    upsert_indirizzario= ''' INSERT INTO
    topo.anncsu_indirizzario (cod_via_anncsu,
    cod_civico_anncsu,
    cod_comune_accesso,
    numero,
    lettera,
    spec,
    metrico,
    progressivo_snc,
    lon,
    lat,
    quota,
    metodo,
    dataora_update)
    values
    ( %s, %s, %s,
    %s, %s, %s,
    %s, %s, %s,
    %s, %s, %s,
    now())
 on conflict (cod_civico_anncsu)/* or you may use [DO NOTHING;] */
    do update
set
    cod_via_anncsu = EXCLUDED.cod_via_anncsu,
    cod_comune_accesso = EXCLUDED.cod_comune_accesso,
    numero = EXCLUDED.numero,
    lettera = EXCLUDED.lettera,
    spec = EXCLUDED.spec,
    metrico = EXCLUDED.metrico,
    progressivo_snc = EXCLUDED.progressivo_snc,
    lon = EXCLUDED.lon,
    lat = EXCLUDED.lat,
    quota = EXCLUDED.quota,
    metodo = EXCLUDED.metodo,
    dataora_update = EXCLUDED.dataora_update;
    '''
    

    errori = 0
    elaborate = 0   
    logger.info("CSV STRADARIO:")
    for nomefile in csv_stradario:
        logger.info(f"  {nomefile}")
    
        with open(nomefile, "r", encoding="utf-8") as f:
            reader = csv.reader(f, delimiter=";")

            # Se il CSV contiene l'intestazione, la salto
            next(reader, None)

            for numero_riga, row in enumerate(reader, start=2):
                # Elimina l'ultimo campo se è vuoto
                if len(row) == 10 and row[-1] == "":
                    row = row[:-1]
                
                # a questo punto controllo che siano 9 campi
                if len(row) != 9:
                    logger.error(f"Riga ignorata, trovati {len(row)} campi: {row}")
                    errori += 1
                    continue

                # Campi vuoti -> NULL
                row = [
                    value.strip() if value.strip() != "" else None
                    for value in row
                ]

                
                try:
                    curr.execute("SAVEPOINT riga_csv")
                    curr.execute(upsert_stradario, row)
                    curr.execute("RELEASE SAVEPOINT riga_csv")
                    elaborate += 1
                
                except psycopg2.Error as e:
                    # Annulla solamente questa INSERT
                    curr.execute("ROLLBACK TO SAVEPOINT riga_csv")
                    curr.execute("RELEASE SAVEPOINT riga_csv")
                    errori += 1
                    logger.error(f"\nERRORE riga CSV {numero_riga} del file {nomefile}")
                    logger.error(f"Dati: {row}")
                    logger.error(f"PostgreSQL: {e.pgerror}")
                    logger.error(f"Codice SQLSTATE: {e.pgcode}")
                
                # commit periodico
                if elaborate % 5000 == 0 and elaborate > 0:
                    conn.commit()
                    logger.info(f" STRADARIO - Elaborate: {elaborate} - Errori: {errori}")
                
        conn.commit()



    errori = 0
    elaborate = 0   
    logger.info("IMPORTO CSV INDIRIZZARIO:")
    for nomefile in csv_indirizzario:
        logger.info(f"  {nomefile}")
    
        with open(nomefile, "r", encoding="utf-8") as f:
            reader = csv.reader(f, delimiter=";")

            # Se il CSV contiene l'intestazione, la salto
            next(reader, None)

            for numero_riga, row in enumerate(reader, start=2):
                # Elimina l'ultimo campo se è vuoto
                row = [row[2]] + row[8:]
                
                
                # Campi vuoti -> NULL
                row = [
                    value.strip() if value.strip() != "" else None
                    for value in row
                ]
                
                
                row[8] = to_decimal(row[8])
                row[9] = to_decimal(row[9])
                
                # a questo punto controllo che siano 9 campi
                if len(row) != 12:
                    logger.error(f"Riga ignorata, trovati {len(row)} campi: {row}")
                    errori += 1
                    continue


                
                try:
                    curr.execute("SAVEPOINT riga_csv")
                    curr.execute(upsert_indirizzario, row)
                    curr.execute("RELEASE SAVEPOINT riga_csv")
                    elaborate += 1
                
                except psycopg2.Error as e:
                    # Annulla solamente questa INSERT
                    curr.execute("ROLLBACK TO SAVEPOINT riga_csv")
                    curr.execute("RELEASE SAVEPOINT riga_csv")
                    errori += 1
                    logger.error(f"\nERRORE riga CSV {numero_riga} del file {nomefile}")
                    logger.error(f"Dati: {row}")
                    logger.error(f"PostgreSQL: {e.pgerror}")
                    logger.error(f"Codice SQLSTATE: {e.pgcode}")
                
                # commit periodico
                if elaborate % 5000 == 0 and elaborate > 0:
                    conn.commit()
                    logger.info(f"INDIRIZZARIO - Elaborate: {elaborate} - Errori: {errori}")
                
        conn.commit()
    
    # check se c_handller contiene almeno una riga 
    error_log_mail(errorfile, 'roberto.marzocchi@amiu.genova.it', os.path.basename(__file__), logger)
    logger.info("chiudo le connessioni in maniera definitiva")
    curr.close()
    conn.close()

if __name__ == "__main__":
    main()



 