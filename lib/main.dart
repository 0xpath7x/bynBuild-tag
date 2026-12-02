import 'dart:async';
import 'dart:convert';
import 'dart:math';
import 'package:flutter/material.dart';
import 'package:flutter/services.dart';
import 'package:mqtt_client/mqtt_client.dart';
import 'package:mqtt_client/mqtt_server_client.dart';
import 'package:shared_preferences/shared_preferences.dart';

const kBroker = 'broker.hivemq.com';
const kM = 'fegchat/v2/m/';
const kP = 'fegchat/v2/p/';

class Room {
  final String label, id;
  const Room(this.label, this.id);
}

const kDefault = [
  Room('عام', 'general'),
  Room('تقنية', 'tech'),
  Room('ألعاب', 'games'),
  Room('رياضة', 'sports'),
  Room('تعارف', 'meet'),
];

class Msg {
  final String uid, name, text;
  final String? quote;
  final DateTime at;
  Msg(this.uid, this.name, this.text, this.at, [this.quote]);
  Map<String, dynamic> toJson() => {
        'u': uid,
        'n': name,
        't': text,
        'a': at.millisecondsSinceEpoch,
        'q': quote
      };
  factory Msg.fromJson(Map<String, dynamic> j) => Msg(
      j['u'] as String,
      j['n'] as String,
      j['t'] as String,
      DateTime.fromMillisecondsSinceEpoch(j['a'] as int),
      j['q'] as String?);
}

class Svc {
  final SharedPreferences p;
  late final String uid;
  late String name;
  final dark = ValueNotifier<bool>(false);
  final status = ValueNotifier<String>('connecting');
  final rooms = <Room>[...kDefault];
  final box = <String, List<Msg>>{};
  final unread = <String>{};
  final presence = <String, String>{};
  final changes = StreamController<String>.broadcast();
  String cur = 'general';
  MqttServerClient? _c;
  Timer? _retry;
  bool _closed = false, _busy = false;
  DateTime _last = DateTime(2000);

  Svc(this.p) {
    var u = p.getString('uid');
    if (u == null) {
      const ch = 'abcdefghijklmnopqrstuvwxyz0123456789';
      final r = Random.secure();
      u = List.generate(8, (_) => ch[r.nextInt(ch.length)]).join();
      p.setString('uid', u);
    }
    uid = u;
    name = p.getString('name') ?? 'زائر${Random().nextInt(9000) + 1000}';
    dark.value = p.getBool('dark') ?? false;
    try {
      for (final s in p.getStringList('custom') ?? <String>[]) {
        final j = jsonDecode(s) as Map<String, dynamic>;
        rooms.add(Room(j['l'] as String, j['i'] as String));
      }
    } catch (_) {}
    for (final r in rooms) {
      box[r.id] = _load(r.id);
    }
  }

  List<Msg> _load(String id) {
    final out = <Msg>[];
    for (final s in p.getStringList('h_$id') ?? <String>[]) {
      try {
        out.add(Msg.fromJson(jsonDecode(s) as Map<String, dynamic>));
      } catch (_) {}
    }
    return out;
  }

  void _save(String id) {
    final l = box[id];
    if (l == null) return;
    p.setStringList('h_$id',
        l.sublist(max(0, l.length - 100)).map((m) => jsonEncode(m.toJson())).toList());
  }

  void _saveRooms() => p.setStringList(
      'custom',
      rooms
          .where((r) => r.id.startsWith('c'))
          .map((r) => jsonEncode({'l': r.label, 'i': r.id}))
          .toList());

  int online(String id) => presence.values.where((r) => r == id).length;

  Future<void> connect() async {
    if (_closed || _busy) return;
    _busy = true;
    _retry?.cancel();
    status.value = 'connecting';
    try {
      await _open();
    } finally {
      _busy = false;
    }
  }

  Future<void> _open() async {
    final c = MqttServerClient(kBroker, 'fc$uid');
    c.port = 1883;
    c.keepAlivePeriod = 20;
    c.connectTimeoutPeriod = 8000;
    c.logging(on: false);
    c.connectionMessage = MqttConnectMessage()
        .withClientIdentifier('fc$uid')
        .withWillTopic('$kP$uid')
        .withWillMessage('off')
        .withWillQos(MqttQos.atMostOnce)
        .withWillRetain()
        .startClean();
    try {
      await c.connect();
    } catch (_) {
      c.disconnect();
      return _fail();
    }
    if (c.connectionStatus?.state != MqttConnectionState.connected) {
      return _fail();
    }
    _c = c;
    c.onDisconnected = () {
      if (identical(_c, c)) _fail();
    };
    c.updates!.listen(_on);
    for (final r in rooms) {
      c.subscribe('$kM${r.id}', MqttQos.atMostOnce);
    }
    c.subscribe('$kP+', MqttQos.atMostOnce);
    status.value = 'online';
    _announce();
  }

  void _fail() {
    _c = null;
    if (_closed) return;
    presence.clear();
    changes.add('*');
    status.value = 'offline';
    _retry?.cancel();
    _retry = Timer(const Duration(seconds: 5), connect);
  }

  void _announce() {
    final c = _c;
    if (c == null || status.value != 'online') return;
    final b = MqttClientPayloadBuilder();
    b.addUTF8String(jsonEncode({'r': cur}));
    c.publishMessage('$kP$uid', MqttQos.atMostOnce, b.payload!, retain: true);
  }

  void setRoom(String id) {
    cur = id;
    unread.remove(id);
    _announce();
  }

  void _on(List<MqttReceivedMessage<MqttMessage>> list) {
    for (final e in list) {
      try {
        final pm = e.payload as MqttPublishMessage;
        final s = utf8.decode(pm.payload.message);
        if (e.topic.startsWith(kP)) {
          final u = e.topic.substring(kP.length);
          if (s == 'off' || s.isEmpty) {
            presence.remove(u);
          } else {
            presence[u] = (jsonDecode(s) as Map<String, dynamic>)['r'] as String;
          }
          changes.add('*');
          continue;
        }
        final room = e.topic.substring(kM.length);
        final l = box[room];
        if (l == null) continue;
        final j = jsonDecode(s) as Map<String, dynamic>;
        final text = (j['t'] as String).trim();
        if (text.isEmpty || text.length > 500) continue;
        var n = (j['n'] as String).trim();
        if (n.isEmpty) n = 'مجهول';
        if (n.length > 20) n = n.substring(0, 20);
        var q = j['q'] as String?;
        if (q != null && q.length > 100) q = q.substring(0, 100);
        l.add(Msg(j['u'] as String, n, text, DateTime.now(), q));
        if (l.length > 200) l.removeAt(0);
        _save(room);
        changes.add(room);
      } catch (_) {}
    }
  }

  String? send(String room, String text, String? quote) {
    final t = text.trim();
    if (t.isEmpty) return null;
    if (status.value != 'online' || _c == null) {
      return 'لا يوجد اتصال بالإنترنت حاليًا';
    }
    if (DateTime.now().difference(_last).inMilliseconds < 800) {
      return 'أرسل ببطء قليلًا';
    }
    _last = DateTime.now();
    final b = MqttClientPayloadBuilder();
    b.addUTF8String(jsonEncode({
      'u': uid,
      'n': name,
      't': t.length > 500 ? t.substring(0, 500) : t,
      'q': quote,
    }));
    _c!.publishMessage('$kM$room', MqttQos.atMostOnce, b.payload!);
    return null;
  }

  String? addRoom(String label) {
    final l = label.trim();
    if (l.isEmpty) return null;
    final short = l.length > 20 ? l.substring(0, 20) : l;
    final hex = utf8
        .encode(short.toLowerCase())
        .map((b) => b.toRadixString(16).padLeft(2, '0'))
        .join();
    final id = 'c$hex';
    if (box.containsKey(id)) return id;
    rooms.add(Room(short, id));
    box[id] = _load(id);
    _saveRooms();
    try {
      _c?.subscribe('$kM$id', MqttQos.atMostOnce);
    } catch (_) {}
    return id;
  }

  void removeRoom(String id) {
    rooms.removeWhere((r) => r.id == id);
    box.remove(id);
    unread.remove(id);
    p.remove('h_$id');
    _saveRooms();
    try {
      _c?.unsubscribe('$kM$id');
    } catch (_) {}
  }

  void clear(String id) {
    box[id]?.clear();
    p.remove('h_$id');
  }

  void dispose() {
    _closed = true;
    _retry?.cancel();
    try {
      final b = MqttClientPayloadBuilder();
      b.addUTF8String('off');
      _c?.publishMessage('$kP$uid', MqttQos.atMostOnce, b.payload!, retain: true);
      _c?.disconnect();
    } catch (_) {}
    changes.close();
  }
}

Future<void> main() async {
  WidgetsFlutterBinding.ensureInitialized();
  final s = Svc(await SharedPreferences.getInstance());
  s.connect();
  runApp(App(s));
}

ThemeData _theme(Brightness b) => ThemeData(
    useMaterial3: true, colorSchemeSeed: const Color(0xFF00796B), brightness: b);

class App extends StatelessWidget {
  final Svc s;
  const App(this.s, {super.key});
  @override
  Widget build(BuildContext context) => ValueListenableBuilder<bool>(
        valueListenable: s.dark,
        builder: (_, d, __) => MaterialApp(
          title: 'دردشة',
          debugShowCheckedModeBanner: false,
          themeMode: d ? ThemeMode.dark : ThemeMode.light,
          theme: _theme(Brightness.light),
          darkTheme: _theme(Brightness.dark),
          builder: (c, w) =>
              Directionality(textDirection: TextDirection.rtl, child: w!),
          home: ChatPage(s),
        ),
      );
}

class ChatPage extends StatefulWidget {
  final Svc s;
  const ChatPage(this.s, {super.key});
  @override
  State<ChatPage> createState() => _ChatPageS();
}

class _ChatPageS extends State<ChatPage> {
  late final Svc s = widget.s;
  late final StreamSubscription<String> sub;
  final tc = TextEditingController();
  Msg? reply;

  Room get room =>
      s.rooms.firstWhere((r) => r.id == s.cur, orElse: () => s.rooms.first);

  @override
  void initState() {
    super.initState();
    sub = s.changes.stream.listen((r) {
      if (!mounted) return;
      if (r != '*' && r != s.cur) s.unread.add(r);
      setState(() {});
    });
  }

  @override
  void dispose() {
    sub.cancel();
    tc.dispose();
    s.dispose();
    super.dispose();
  }

  Color _col(String uid) => HSLColor.fromAHSL(
          1, uid.codeUnits.fold<int>(0, (a, b) => (a * 31 + b) % 360).toDouble(), .55, .42)
      .toColor();

  String _t(DateTime d) =>
      '${d.hour.toString().padLeft(2, '0')}:${d.minute.toString().padLeft(2, '0')}';

  void _toast(String m) => ScaffoldMessenger.of(context)
    ..clearSnackBars()
    ..showSnackBar(SnackBar(content: Text(m)));

  Future<String?> _ask(String title, String init, String hint) {
    final c = TextEditingController(text: init);
    return showDialog<String>(
      context: context,
      builder: (d) => AlertDialog(
        title: Text(title),
        content: TextField(
            controller: c,
            maxLength: 20,
            autofocus: true,
            decoration: InputDecoration(
                hintText: hint, border: const OutlineInputBorder())),
        actions: [
          TextButton(
              onPressed: () => Navigator.pop(d), child: const Text('إلغاء')),
          FilledButton(
              onPressed: () => Navigator.pop(d, c.text.trim()),
              child: const Text('موافق')),
        ],
      ),
    );
  }

  Future<bool> _yes(String msg) async =>
      await showDialog<bool>(
        context: context,
        builder: (d) => AlertDialog(
          content: Text(msg),
          actions: [
            TextButton(
                onPressed: () => Navigator.pop(d, false),
                child: const Text('إلغاء')),
            FilledButton(
                onPressed: () => Navigator.pop(d, true),
                child: const Text('نعم')),
          ],
        ),
      ) ??
      false;

  void _send() {
    if (tc.text.trim().isEmpty) return;
    String? q;
    if (reply != null) {
      final t = reply!.text;
      q = '${reply!.name}: ${t.length > 60 ? t.substring(0, 60) : t}';
    }
    final err = s.send(s.cur, tc.text, q);
    if (err != null) {
      _toast(err);
    } else {
      tc.clear();
      setState(() => reply = null);
    }
  }

  Future<void> _join() async {
    final v = await _ask('دخول غرفة خاصة', '',
        'اكتب اسم الغرفة (من يكتب نفس الاسم يدخلها)');
    if (v == null || v.isEmpty) return;
    final id = s.addRoom(v);
    if (id != null) setState(() => s.setRoom(id));
  }

  Future<void> _menu(String v) async {
    if (v == 'name') {
      final n = await _ask('اسمك في الدردشة', s.name, '');
      if (n != null && n.isNotEmpty) {
        s.name = n;
        await s.p.setString('name', n);
        setState(() {});
      }
    } else if (v == 'dark') {
      s.dark.value = !s.dark.value;
      s.p.setBool('dark', s.dark.value);
    } else if (v == 'clear') {
      if (await _yes('مسح سجل هذه الغرفة من جهازك؟')) {
        s.clear(s.cur);
        setState(() {});
      }
    } else if (v == 'del') {
      if (await _yes('حذف غرفة "${room.label}" من قائمتك؟')) {
        s.removeRoom(s.cur);
        setState(() => s.setRoom('general'));
      }
    } else if (v == 'about') {
      if (!mounted) return;
      showAboutDialog(
        context: context,
        applicationName: 'دردشة',
        applicationVersion: '1.0.0',
        children: const [
          Text('تطبيق دردشة فورية بدون تسجيل أو حساب.\n'
              '• مبني بـ Flutter.\n'
              '• الإرسال اللحظي عبر بروتوكول MQTT.\n'
              '• عدد المتصلين يُحسب لحظيًا (Presence).\n'
              '• سجل المحادثات يُحفظ على جهازك.\n'
              '• غرف خاصة بالاسم، والرد على الرسائل.'),
        ],
      );
    }
  }

  void _actions(Msg m) {
    showModalBottomSheet(
      context: context,
      builder: (c) => SafeArea(
        child: Column(mainAxisSize: MainAxisSize.min, children: [
          ListTile(
            leading: const Icon(Icons.reply),
            title: const Text('رد'),
            onTap: () {
              Navigator.pop(c);
              setState(() => reply = m);
            },
          ),
          ListTile(
            leading: const Icon(Icons.copy),
            title: const Text('نسخ'),
            onTap: () {
              Clipboard.setData(ClipboardData(text: m.text));
              Navigator.pop(c);
            },
          ),
        ]),
      ),
    );
  }

  Widget _bubble(Msg m) {
    final me = m.uid == s.uid;
    final cs = Theme.of(context).colorScheme;
    final bubble = GestureDetector(
      onLongPress: () => _actions(m),
      child: Container(
        padding: const EdgeInsets.fromLTRB(12, 8, 12, 6),
        constraints:
            BoxConstraints(maxWidth: MediaQuery.of(context).size.width * 0.72),
        decoration: BoxDecoration(
          color: me ? cs.primaryContainer : cs.surfaceContainerHighest,
          borderRadius: BorderRadius.circular(16),
        ),
        child: Column(
          crossAxisAlignment: CrossAxisAlignment.start,
          mainAxisSize: MainAxisSize.min,
          children: [
            if (!me)
              Text(m.name,
                  style: TextStyle(
                      fontSize: 12,
                      fontWeight: FontWeight.bold,
                      color: _col(m.uid))),
            if (m.quote != null)
              Container(
                margin: const EdgeInsets.symmetric(vertical: 4),
                padding: const EdgeInsets.all(6),
                decoration: BoxDecoration(
                  color: cs.surface.withOpacity(.5),
                  borderRadius: BorderRadius.circular(8),
                  border: BorderDirectional(
                      start: BorderSide(color: cs.primary, width: 3)),
                ),
                child: Text(m.quote!,
                    maxLines: 2,
                    overflow: TextOverflow.ellipsis,
                    style: const TextStyle(fontSize: 12)),
              ),
            Text(m.text, style: const TextStyle(fontSize: 15)),
            Text(_t(m.at), style: TextStyle(fontSize: 10, color: cs.outline)),
          ],
        ),
      ),
    );
    return Align(
      alignment:
          me ? AlignmentDirectional.centerStart : AlignmentDirectional.centerEnd,
      child: Padding(
        padding: const EdgeInsets.symmetric(vertical: 3, horizontal: 10),
        child: Row(
          mainAxisSize: MainAxisSize.min,
          crossAxisAlignment: CrossAxisAlignment.end,
          children: [
            bubble,
            if (!me) ...[
              const SizedBox(width: 6),
              CircleAvatar(
                radius: 14,
                backgroundColor: _col(m.uid),
                child: Text(String.fromCharCode(m.name.runes.first),
                    style: const TextStyle(color: Colors.white, fontSize: 13)),
              ),
            ],
          ],
        ),
      ),
    );
  }

  @override
  Widget build(BuildContext context) {
    final list = s.box[s.cur] ?? <Msg>[];
    final cs = Theme.of(context).colorScheme;
    final isCustom = s.cur.startsWith('c');
    return Scaffold(
      appBar: AppBar(
        title: Column(
          crossAxisAlignment: CrossAxisAlignment.start,
          children: [
            const Text('دردشة'),
            Text(
              s.status.value == 'online'
                  ? '${s.presence.length} متصل الآن • ${s.online(s.cur)} في هذه الغرفة'
                  : 'غير متصل',
              style: TextStyle(fontSize: 12, color: cs.outline),
            ),
          ],
        ),
        actions: [
          PopupMenuButton<String>(
            onSelected: _menu,
            itemBuilder: (_) => [
              const PopupMenuItem(value: 'name', child: Text('تغيير الاسم')),
              PopupMenuItem(
                  value: 'dark',
                  child: Text(s.dark.value ? 'الوضع الفاتح' : 'الوضع الداكن')),
              const PopupMenuItem(value: 'clear', child: Text('مسح سجل الغرفة')),
              if (isCustom)
                const PopupMenuItem(value: 'del', child: Text('حذف الغرفة')),
              const PopupMenuItem(value: 'about', child: Text('حول التطبيق')),
            ],
          ),
        ],
      ),
      body: Column(
        children: [
          ValueListenableBuilder<String>(
            valueListenable: s.status,
            builder: (_, v, __) => v == 'online'
                ? const SizedBox.shrink()
                : Material(
                    color: cs.errorContainer,
                    child: Padding(
                      padding: const EdgeInsets.symmetric(
                          horizontal: 12, vertical: 6),
                      child: Row(children: [
                        if (v == 'connecting')
                          const SizedBox(
                              width: 14,
                              height: 14,
                              child: CircularProgressIndicator(strokeWidth: 2))
                        else
                          const Icon(Icons.wifi_off, size: 16),
                        const SizedBox(width: 8),
                        Expanded(
                            child: Text(v == 'connecting'
                                ? 'جارٍ الاتصال…'
                                : 'لا يوجد اتصال، تتم إعادة المحاولة تلقائيًا')),
                        if (v == 'offline')
                          TextButton(
                              onPressed: s.connect,
                              child: const Text('إعادة الآن')),
                      ]),
                    ),
                  ),
          ),
          SizedBox(
            height: 52,
            child: ListView(
              scrollDirection: Axis.horizontal,
              padding: const EdgeInsets.symmetric(horizontal: 10, vertical: 8),
              children: [
                for (final r in s.rooms)
                  Padding(
                    padding: const EdgeInsetsDirectional.only(end: 8),
                    child: ChoiceChip(
                      selected: r.id == s.cur,
                      label: Badge(
                          smallSize: 8,
                          isLabelVisible: s.unread.contains(r.id),
                          child: Text(r.label)),
                      onSelected: (_) => setState(() {
                        reply = null;
                        s.setRoom(r.id);
                      }),
                    ),
                  ),
                ActionChip(
                    avatar: const Icon(Icons.add, size: 18),
                    label: const Text('غرفة خاصة'),
                    onPressed: _join),
              ],
            ),
          ),
          Expanded(
            child: list.isEmpty
                ? const Center(
                    child: Padding(
                      padding: EdgeInsets.all(24),
                      child: Text(
                        'لا رسائل بعد في هذه الغرفة 👋\nابدأ المحادثة، وأي شخص يفتح التطبيق سيراها لحظيًا',
                        textAlign: TextAlign.center,
                      ),
                    ),
                  )
                : ListView.builder(
                    reverse: true,
                    padding: const EdgeInsets.symmetric(vertical: 8),
                    itemCount: list.length,
                    itemBuilder: (_, i) => _bubble(list[list.length - 1 - i]),
                  ),
          ),
          if (reply != null)
            Material(
              color: cs.surfaceContainerHighest,
              child: Padding(
                padding: const EdgeInsets.symmetric(horizontal: 12, vertical: 4),
                child: Row(children: [
                  Icon(Icons.reply, size: 18, color: cs.primary),
                  const SizedBox(width: 8),
                  Expanded(
                      child: Text('${reply!.name}: ${reply!.text}',
                          maxLines: 1, overflow: TextOverflow.ellipsis)),
                  IconButton(
                      icon: const Icon(Icons.close, size: 18),
                      onPressed: () => setState(() => reply = null)),
                ]),
              ),
            ),
          SafeArea(
            top: false,
            child: Padding(
              padding: const EdgeInsets.fromLTRB(10, 4, 10, 8),
              child: Row(
                crossAxisAlignment: CrossAxisAlignment.end,
                children: [
                  Expanded(
                    child: TextField(
                      controller: tc,
                      minLines: 1,
                      maxLines: 4,
                      maxLength: 500,
                      textInputAction: TextInputAction.newline,
                      decoration: InputDecoration(
                        hintText: 'اكتب رسالة…',
                        counterText: '',
                        filled: true,
                        contentPadding: const EdgeInsets.symmetric(
                            horizontal: 16, vertical: 10),
                        border: OutlineInputBorder(
                            borderRadius: BorderRadius.circular(24),
                            borderSide: BorderSide.none),
                      ),
                    ),
                  ),
                  const SizedBox(width: 8),
                  IconButton.filled(
                    onPressed: _send,
                    icon: const Icon(Icons.send),
                    tooltip: 'إرسال',
                  ),
                ],
              ),
            ),
          ),
        ],
      ),
    );
  }
}
