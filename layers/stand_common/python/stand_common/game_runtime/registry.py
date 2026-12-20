"""Registration is static. Plugins load AWS-dependent rules only on use."""
from stand_common.games.basket.plugin import BASKET
from stand_common.games.cross.plugin import CROSS
from stand_common.games.drive.plugin import DRIVE
from stand_common.games.empareja2.plugin import EMPAREJA2
from stand_common.games.impostor.plugin import IMPOSTOR
from stand_common.games.letras.plugin import LETRAS
from stand_common.games.ruleta.plugin import RULETA
from stand_common.games.stack.plugin import STACK
from stand_common.games.t1mer.plugin import T1MER

GAMES = {game.name: game for game in (BASKET, CROSS, DRIVE, EMPAREJA2, IMPOSTOR, LETRAS, RULETA, STACK, T1MER)}
