import requests
from collections import deque
from helpers import send_to_telex_channel, send_to_filter_integration

class Node:
    def __init__(self, data):
        self.id = data['id']
        self.name = data['name']
        self.settings = data['settings'] or {}
        self.is_filter = data['is_filter']
        self.send_to_channel = data['to_channel']

        self.details = None
        self.children = []
        self.parent = None


        json_url = data['json_url']
        integration_json = requests.get(json_url).json()['data']

        try:
            self.target_url = integration_json['target_url']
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
        for rootnode in self.root_nodes:
            bfs_queue = deque([rootnode])
            visited = set([rootnode])

            passed_message = payload
            print(passed_message)

            while bfs_queue:
                node = bfs_queue.popleft()

                message_content = passed_message['message_content']
                return_url = passed_message['return_url']
                message_type = message_content['type']
                is_filter_integration = node.is_filter
                send_to_channel = True #node.send_to_channel

                integration_response = None

                if is_filter_integration:
                    request_obj = {
                        "message_content": message_content,
                        "settings": node.settings
                    }
                    integration_target_url = node.target_url

                    try:
                        integration_response = send_to_filter_integration(integration_target_url, request_obj)
                        # passed_message['message_content'] = integration_response
                    except:
                        print(f"{node.name} Integration unrecheable")
                        continue

                    try:
                        if message_type == 'message/thread' and send_to_channel:
                            message_content['message'] = integration_response['message']
                            send_to_telex_channel(return_url, message_content)
                        elif message_type == 'webhook' and send_to_channel:
                            pass
                    except:
                        print("Failed to send to Telex channel")
                        continue

                for child in node.children:
                    if child not in visited:
                        visited.add(child)
                        bfs_queue.append(child)


if __name__ == "__main__":
    from database import fetch_rows
    import redis
    import json
    redis_client = redis.Redis(host='localhost', port=6379, db=0)

    def get_cached_integrations():
        cache_key = "dag_integrations"
        cached_data = redis_client.get(cache_key)
        
        if cached_data:
            return json.loads(cached_data)
        else:
            integrations = fetch_rows("SELECT * FROM dag")
            redis_client.setex(cache_key, 3600, json.dumps(integrations))  # Cache for 1 hour
            return integrations
        
    integrations = get_cached_integrations()
    dag = Dag(integrations)
    # dag.print_graph()

    msg_data = {"channel_id":"0192142c-5969-7a42-8f27-e27d678bfe21","message_content":{"channel_id":"0192142c-5969-7a42-8f27-e27d678bfe21","message":"\u003cp\u003eFuck! I hate niggas\u003c/p\u003e\u003cp\u003e\u003c/p\u003e","thread_id":"0192752c-11e0-7734-a01c-8ac9e58c8248","type":"message/thread","user_id":"0192142c-02cc-7a41-b8bf-d0b7dc73d91b"},"return_url":"https://api.staging.telex.im/api/v1/channels/backend-queue"}
    channel_data = {"channel_id":"0192142c-5969-7a42-8f27-e27d678bfe21","thread_id":"","user_id":"","return_url":"https://api.staging.telex.im/v1/backend-queue/return","message":"test_webhook_url","type":"webhook"}

    dag.process_message(msg_data)
    # dag.process_message(channel_data)
