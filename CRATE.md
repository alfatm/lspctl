# scia-lspctl

The fork of [lspctl](https://github.com/spiritledsoftware/lspctl) that [scia](https://crates.io/crates/scia) embeds as a
library. It starts language servers, keeps them warm, asks them questions, and previews and applies their edits. The
original is by Spirit Led Software, under the same licences.

It has a name of its own only because crates.io takes no dependency on a Git commit. **It is not the place to get the
`lspctl` command**: that is [`lspctl`](https://crates.io/crates/lspctl), and this crate would install another build of it
under the same name.

The library is still called `lspctl` in code. Its interface follows the needs of scia, which pins one exact version; a
later one may change it. What it does and promises is in
[docs/library.md](https://github.com/alfatm/lspctl/blob/scia/docs/library.md).

| Version | Built on |
|---|---|
| 0.2.0 | lspctl 0.1.5 |
| 0.2.1 | the same, and `execute_command` in the library |
| 0.2.2 | the same, and `symbols_of` in the library |
