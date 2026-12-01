use crate::{CommandResponse, Subscriber, commands::CommandFnArgs, format_bulk_string};
use std::collections::HashSet;

use crate::{
    RespServer, Storage, StorageType, format_array, format_error_string, format_integer_string,
    format_simple_string, get_bulk_string_arg, resp::error::RespError,
};

impl RespServer {
    pub async fn unsubscribe(
        &mut self,
        CommandFnArgs {
            mut args,
            cmd_string,
        }: CommandFnArgs,
    ) -> Result<CommandResponse, RespError> {
        let ss = Subscriber {
            conn_no: self.connection_no,
            tx: self.tcp_tx.as_ref().cloned().unwrap(),
        };
        let mut channels = self.channels.lock().unwrap();
        let mut subbed_channels = channels.values().filter(|hs| hs.contains(&ss)).count();
        let c_name = get_bulk_string_arg(args.next())?;
        if let Some(chan) = channels.get_mut(&c_name)
            && chan.remove(&ss)
        {
            subbed_channels -= 1;
        }
        Ok(CommandResponse::Single(format_array(&[
            format_bulk_string("unsubscribe".to_string()),
            format_bulk_string(c_name),
            format_integer_string(subbed_channels as isize),
        ])))
    }
}
