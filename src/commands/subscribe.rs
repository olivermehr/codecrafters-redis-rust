use crate::{ClientMode, CommandResponse, Subscriber, commands::CommandFnArgs, format_bulk_string};
use std::collections::HashSet;

use crate::{
    RespServer, Storage, StorageType, format_array, format_error_string, format_integer_string,
    format_simple_string, get_bulk_string_arg, resp::error::RespError,
};

impl RespServer {
    pub async fn subscribe(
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
        let c_name = get_bulk_string_arg(args.next())?;
        let mut channels = self.channels.lock().unwrap();
        let mut subbed_channels = channels.values().filter(|hs| hs.contains(&ss)).count();
        let entry = channels.entry(c_name.clone()).or_default();
        if entry.insert(ss) {
            subbed_channels += 1;
        }
        let mut client_mode = self.client_state.lock().unwrap();
        if let ClientMode::AllCommands = *client_mode {
            *client_mode = ClientMode::Subscribe;
        }
        Ok(CommandResponse::Single(format_array(&[
            format_bulk_string("subscribe".to_string()),
            format_bulk_string(c_name),
            format_integer_string(subbed_channels as isize),
        ])))
    }
}
