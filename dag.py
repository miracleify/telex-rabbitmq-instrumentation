import requests
import json
from helpers import send_to_telex_channel, send_to_filter_integration

class Node:
    def __init__(self, data):
        self.id = data['id']
        self.name = data['name']
        self.settings = data['settings'] or {}

        self.details = None
        self.children = []
        self.parent = None

        json_url = data['json_url']
        integration_json = requests.get(json_url).json()['data']

        
        try:
            self.details = {
                "target_url": integration_json['target_url'],
                "is_filter": data['is_filter'],
                "send_to_channel": data['to_channel']
            }
        except:
            pass


    def add_child(self, child):
        self.children.append(child)
        child.parent = self

class Dag:
    def __init__(self, integrations):
        self.nodes = {}
        self.root_nodes = []

        for integration in integrations:
            node = Node(integration)
            self.nodes[integration['id']] = node

        for integration in integrations:
            if not integration['parent_id']:
                self.root_nodes.append(self.nodes[integration['id']])
            else:
                parent_node = self.nodes[integration['parent_id']]
                parent_node.add_child(self.nodes[integration['id']])

    def add_node(self, new_integration):
        new_node = Node(new_integration)
        self.nodes[new_integration['id']] = new_node

        if not new_integration['parent_id']:
            self.root_nodes.append(new_node)
        else:
            parent_node = self.nodes[new_integration['parent_id']]
            parent_node.add_child(new_node)

    def print_graph(self):
        def print_node(node, level=0):
            print("    " * level + f"- {node.name} (ID: {node.id})")
            for child in node.children:
                print_node(child, level + 1)

        for root in self.root_nodes:
            print_node(root)

    def process_message(self, payload):
        for node in self.root_nodes:
            message_content = payload['message_content']
            return_url = payload['return_url']
            message_type = message_content['type']
            is_filter_integration = node.details['is_filter']
            send_to_channel = True #node.details['send_to_channel']

            integration_response = None

            if is_filter_integration:
                request_obj = {
                    "message_content": message_content,
                    "settings": node.settings
                }
                integration_target_url = node.details['target_url']
                integration_response = send_to_filter_integration(integration_target_url, request_obj)

            if message_type == 'message/thread' and send_to_channel:
                message_content['message'] = integration_response['message']
                send_to_telex_channel(return_url, message_content)
            elif message_type == 'webhook' and send_to_channel:
                pass

            # for child in node.children:
            #     self.process_message(payload)


if __name__ == "__main__":
    from database import fetch_rows
    integrations = fetch_rows("SELECT * FROM dag")
    dag = Dag(integrations)
    # dag.print_graph()

    msg_data = {"channel_id":"0192142c-5969-7a42-8f27-e27d678bfe21","message_content":{"channel_id":"0192142c-5969-7a42-8f27-e27d678bfe21","message":"\u003cp\u003eI love boobs man\u003c/p\u003e\u003cp\u003e\u003c/p\u003e","thread_id":"0192752c-11e0-7734-a01c-8ac9e58c8248","type":"message/thread","user_id":"0192142c-02cc-7a41-b8bf-d0b7dc73d91b"},"return_url":"https://api.staging.telex.im/api/v1/channels/backend-queue"}
    channel_data = {"channel_id":"0192142c-5969-7a42-8f27-e27d678bfe21","thread_id":"","user_id":"","return_url":"https://api.staging.telex.im/v1/backend-queue/return","message":"test_webhook_url","type":"webhook"}

    dag.process_message(msg_data)
    dag.process_message(channel_data)
