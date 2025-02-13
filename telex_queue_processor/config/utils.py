def get_return_url(env, channel_id):
    if env == "staging":
        return f"https://ping.staging.telex.im/v1/return/{channel_id}"
    elif env == "prod":
        return f"https://ping.telex.im/v1/return/{channel_id}"
    elif env == "local_staging":
        return f"http://ping.staging.telextest.im/v1/return/{channel_id}"
    elif env == "local_prod":
        return f"http://ping.telextest.im/v1/return/{channel_id}"    
    
    return None