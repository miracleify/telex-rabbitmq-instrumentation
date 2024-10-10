from flask import Flask
import time

app = Flask(__name__)

@app.route("/<anything>", methods=["GET", "POST"])
def handler(anything):
    time.sleep(1)
    
    return f"Processed {anything} successfully!\n"


if __name__ == "__main__":
    app.run(port=4000, debug=True)