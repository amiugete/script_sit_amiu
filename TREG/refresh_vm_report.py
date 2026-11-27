#!/usr/bin/env python
# -*- coding: utf-8 -*-

# AMIU copyleft 2026
# Roberto Marzocchi, Roberta Fagandini

'''
Scopo dello script è fare il refreh delle viste materializzate per il report giornaliero
delle consuntivazioni
'''

import inspect
import json
import os  # ,shutil,glob
import re
import sys
from datetime import date, datetime, time, timedelta, timezone

# per la gestione della mia zona
import pytz
import requests
from requests.exceptions import HTTPError

#import getopt  # per gestire gli input

#import pymssql


tz_roma = pytz.timezone('Europe/Rome')

import locale

import cx_Oracle
import psycopg2
import xlsxwriter

currentdir = os.path.dirname(os.path.realpath(__file__))
parentdir = os.path.dirname(currentdir)
sys.path.append(parentdir)
# libreria per invio mail
import email
import logging
import mimetypes
import smtplib
import ssl
import uuid
from email import encoders
from email.message import Message
from email.mime.audio import MIMEAudio
from email.mime.base import MIMEBase
from email.mime.image import MIMEImage
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText

# per mandare file a EKOVISION
import pysftp

from crea_dizionario_da_query import *
from credenziali import *
from invio_messaggio import *
from tappa_prevista import *

#import requests



















    
    

def main():
      

    path=os.path.dirname(sys.argv[0]) 
    nome=os.path.basename(__file__).replace('.py','')
    #tmpfolder=tempfile.gettempdir() # get the current temporary directory
    logfile='{0}/log/{1}.log'.format(path,nome)
    errorfile='{0}/log/error_{1}.log'.format(path,nome)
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


    
    logger.info('Il PID corrente è {0}'.format(os.getpid()))
    
    # abbiamo notato che ogni tanto si incarta nel fare l'upload delle liste di wastcollection quindi lo gestiamo con più tentativi
            
    # Get today's date
    #presentday = datetime.now() # or presentday = datetime.today()
    oggi=datetime.today()
    oggi=oggi.replace(hour=0, minute=0, second=0, microsecond=0)
    oggi=date(oggi.year, oggi.month, oggi.day)
    #logging.debug('Oggi {}'.format(oggi))
    

    
    # connessione a SIT
    nome_db=db
    logger.info('Connessione al db {}'.format(nome_db))
    conn = psycopg2.connect(dbname=nome_db,
                        port=port,
                        user=user,
                        password=pwd,
                        host=host)


    curr = conn.cursor()
    curr_check = conn.cursor()
    
    conn.autocommit = False

    
    logger.info('refresh delle viste materializzate per il report giornaliero delle consuntivazioni')
    
    logger.info('RACCOLTA GIORNALIERA')
    query_sql = '''refresh MATERIALIZED VIEW CONCURRENTLY consunt.mv_report_raccolta_giorno ;'''
    curr.execute(query_sql)
    conn.commit()
    
    
    logger.info('SPAZZAMENTO GIORNALIERA')
    query_sql2 = '''refresh MATERIALIZED VIEW CONCURRENTLY consunt.mv_report_spazz_giorno;'''
    curr.execute(query_sql2)
    conn.commit()
    logger.info('refresh delle viste materializzate per il report giornaliero delle consuntivazioni completato')
    
    # check se c_handller contiene almeno una riga 
    error_log_mail(errorfile, 'assterritorio@amiu.genova.it', os.path.basename(__file__), logger)
    
    
    logger.info("chiudo le connessioni in maniera definitiva")
    curr.close()
    curr_check.close()
    conn.close()
    

    
    
    
    
    
    
    
    
if __name__ == "__main__":
    main() 