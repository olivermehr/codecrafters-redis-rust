use crate::{CommandResponse, commands::CommandFnArgs, format_bulk_string};
use std::collections::HashSet;

use crate::{
    RespServer, Storage, StorageType, format_array, format_error_string, format_integer_string,
    format_simple_string, get_bulk_string_arg, resp::error::RespError,
};

impl RespServer {
    pub async fn publish(
        &mut self,
        CommandFnArgs {
            mut args,
            cmd_string,
        }: CommandFnArgs,
    ) -> Result<CommandResponse, RespError> {
        let c_name = get_bulk_string_arg(args.next())?;
        let message = get_bulk_string_arg(args.next())?;
        let channel;
        {
            let channels = self.channels.lock().unwrap();
            channel = channels.get(&c_name).cloned().unwrap_or_default();
        }

        let len = channel.len();
        for s in channel {
            s.tx.send(Ok(CommandResponse::Single(format_array(&[
                format_bulk_string("message".to_string()),
                format_bulk_string(c_name.clone()),
                format_bulk_string(message.clone()),
            ]))))
            .await;
        }
        Ok(CommandResponse::Single(format_integer_string(len as isize)))
    }
}
