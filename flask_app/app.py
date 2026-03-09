from flask import Flask, render_template, jsonify
from threading import Thread
import pandas as pd
import time


app = Flask(__name__)

service_dict=None


# Mockup function to get information
def get_info():
    # Mockup DataFrame
    a=pd.DataFrame(service_dict)
    return a

# Route to render template with information
@app.route('/')
def index():
    df=get_info()
    return render_template('index.html', tables=[df.to_html(classes='data', header="true")], titles=df.columns.values)

# Route to update table data
@app.route('/update_table')
def update_table():
    df=get_info()
    return df.to_html(classes='data', header="true")

def run_wsgi(host,port): #性能更好
    from gevent import pywsgi
    server = pywsgi.WSGIServer((host, port), app)
    server.serve_forever()  

def run(host,port):
    app.run(host,port)

if __name__ == '__main__':
    app.run()

